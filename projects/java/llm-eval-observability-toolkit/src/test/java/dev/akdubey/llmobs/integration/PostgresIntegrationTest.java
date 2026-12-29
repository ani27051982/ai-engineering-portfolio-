package dev.akdubey.llmobs.integration;

import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.error;
import static dev.akdubey.llmobs.support.TestSpans.llm;
import static dev.akdubey.llmobs.support.TestSpans.span;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.alerts.AlertEngine;
import dev.akdubey.llmobs.cli.LocalToolkit;
import dev.akdubey.llmobs.offline.DatasetItem;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.store.AlertRecord;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.SpanSelector;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import dev.akdubey.llmobs.support.Goldens;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The service with the postgres profile against a real PostgreSQL: Flyway, idempotent ingest, trace queries
 * with evaluator results, offline runs, alert transitions recorded once, and the whole demo day giving the same
 * report as the in-memory store (the regression golden). Each run uses its own schema, dropped at the end.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresIntegrationTest {

    private static final String A = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String B = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private final String run = AppInstance.suffix();
    private final String schema = "llmobs_it_" + run;
    private final String demoSchema = "llmobs_it_demo_" + run;
    private AppInstance app;

    @BeforeAll
    void start() {
        app = AppInstance.start(List.of("postgres"), AppInstance.postgresProperties(schema));
    }

    @AfterAll
    void stop() {
        if (app != null) {
            app.close();
        }
        AppInstance.dropSchema(schema);
        AppInstance.dropSchema(demoSchema);
    }

    @Test
    void ingestIsIdempotentAndQueriesReadPostgres() {
        var body = batch(span(A, "a000000000000001", null, "agent support-bot", "agent", 0, 2000),
                llm(A, "a000000000000002", "a000000000000001", "support.answer", "standin-pro", 100, 1800,
                        "Your order BF-1 shipped on Monday."),
                error(llm(B, "b000000000000001", null, "support.answer", "standin-lite", 5000, 300, null), "timeout"));
        var first = app.post("/v1/traces", null, body);
        assertThat(first.status()).isEqualTo(200);
        assertThat(first.body().get("accepted").asInt()).isEqualTo(3);
        var again = app.post("/v1/traces", null, body);
        assertThat(again.body().get("accepted").asInt()).isZero();
        assertThat(again.body().get("duplicates").asInt()).isEqualTo(3);

        JdbcTemplate jdbc = app.bean(JdbcTemplate.class);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM spans", Long.class)).isEqualTo(3);
        // Flyway also records the schema it created (type SCHEMA); count only the applied SQL migrations.
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM flyway_schema_history WHERE success AND type = 'SQL'", Long.class))
                .isEqualTo(2);

        JsonNode list = app.get("/v1/traces?status=ERROR").body();
        assertThat(list.get("traces")).hasSize(1);
        assertThat(list.get("traces").get(0).get("trace_id").asText()).isEqualTo(B);
        JsonNode slow = app.get("/v1/traces?min_latency_ms=2000").body();
        assertThat(slow.get("traces")).hasSize(1);
        assertThat(slow.get("traces").get(0).get("trace_id").asText()).isEqualTo(A);
        assertThat(app.get("/v1/traces?route=support.answer&min_latency_ms=2000.001").body().get("traces")).isEmpty();
        JsonNode trace = app.get("/v1/traces/" + A).body();
        assertThat(trace.get("spans")).hasSize(2);
        assertThat(trace.at("/spans/1/offset_ms").asDouble()).isEqualTo(100.0);
        assertThat(trace.at("/spans/1/cost_usd").asDouble()).isEqualTo(0.0045);
        assertThat(trace.at("/spans/1/evals")).isNotEmpty();
        assertThat(trace.at("/spans/0/evals")).isEmpty();
        // The failed call is priced at 0 tokens: cost 0, not null.
        assertThat(app.get("/v1/traces/" + B).body().get("cost_usd").asDouble()).isZero();
        assertThat(app.get("/readyz").status()).isEqualTo(200);
    }

    @Test
    void offlineRunsAreStoredAndCompared() {
        LocalToolkit kit = LocalToolkit.create(Clock.systemUTC());
        List<DatasetItem> items = DatasetItem.load(DatasetItem.DEFAULT_DATASET);
        for (String v : List.of("pro", "lite")) {
            var report = kit.offlineRunner().run(DatasetItem.DEFAULT_DATASET, items, v, Instant.now(), null);
            assertThat(app.post("/v1/offline/runs", null, report).status()).isEqualTo(200);
        }
        assertThat(app.get("/v1/offline/runs").body().get("runs")).hasSize(2);
        JsonNode cmp = app.get("/v1/offline/compare?baseline=offline-pro&candidate=offline-lite").body();
        assertThat(cmp.get("passed").asBoolean()).isFalse();
        assertThat(cmp.get("failures").toString()).isEqualTo("[\"pass_rate\",\"evaluator:json_schema\"]");
    }

    @Test
    void alertTransitionIsRecordedOnceAcrossReplicas() {
        Store store = app.bean(Store.class);
        Instant t = Instant.parse("2026-12-03T10:00:00Z");
        AlertRecord firing = new AlertRecord(AlertEngine.alertId("it-rule", t), "it-rule", "pii_leak_count",
                "it-rule", "critical", "firing", 1.0, 0, Map.of(), t, t, null, t, "test");
        assertThat(store.transitionAlert(null, firing, t, null)).isTrue();
        assertThat(store.transitionAlert(null, firing, t, null)).isFalse();
        assertThat(store.openAlert("it-rule")).isPresent();
        AlertRecord resolved = firing.with("resolved", 0.0, t, t.plusSeconds(60), t.plusSeconds(60));
        // A replica that read an older state changes nothing, neither the state nor by its running value.
        assertThat(store.transitionAlert("pending", resolved, t.plusSeconds(60), null)).isFalse();
        store.updateAlertValue(firing.with("pending", 9.0, null, null, t));
        assertThat(store.deletePendingAlert(firing.alertId())).isFalse();
        assertThat(store.openAlert("it-rule").orElseThrow().state()).isEqualTo("firing");
        assertThat(store.openAlert("it-rule").orElseThrow().value()).isEqualTo(1.0);
        assertThat(store.transitionAlert("firing", resolved, t.plusSeconds(60), null)).isTrue();
        assertThat(store.openAlert("it-rule")).isEmpty();
        assertThat(app.get("/v1/alerts?state=resolved").body().get("alerts").get(0).get("rule").asText())
                .isEqualTo("it-rule");
    }

    private static List<String> ids(List<StoredSpan> spans) {
        return spans.stream().map(StoredSpan::spanId).sorted().toList();
    }

    private static void outboxRow(JdbcTemplate jdbc, String key, String state, Instant at) {
        jdbc.update("INSERT INTO outbox (topic, record_key, payload, headers, created_at) "
                + "VALUES ('alerts', ?, ?, '{}'::jsonb, ?)", key, state, Timestamp.from(at));
    }

    @Test
    void oneRelayPublishesAtATimeAndOldRowsAreDeleted() throws Exception {
        Store store = app.bean(Store.class);
        JdbcTemplate jdbc = app.bean(JdbcTemplate.class);
        Instant old = Instant.parse("2026-11-01T00:00:00Z");
        outboxRow(jdbc, "r", "firing", old);
        outboxRow(jdbc, "r", "resolved", old);
        CountDownLatch sending = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        CompletableFuture<Integer> slow = CompletableFuture.supplyAsync(() -> store.relayOutbox(1, batch -> {
            sending.countDown();
            try {
                go.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return Store.Relayed.published(batch);
        }));
        assertThat(sending.await(10, TimeUnit.SECONDS)).isTrue();
        // "firing" is on its way at one replica: another one must not publish "resolved" in the meantime.
        assertThat(store.relayOutbox(10, Store.Relayed::published)).isZero();
        go.countDown();
        assertThat(slow.get(10, TimeUnit.SECONDS)).isEqualTo(1);
        assertThat(store.relayOutbox(10, batch -> new Store.Relayed(List.of(), Map.of(batch.getFirst(), "too large"))))
                .isEqualTo(1);
        assertThat(store.outboxPending()).isZero();
        assertThat(jdbc.queryForObject("SELECT error FROM outbox WHERE failed_at IS NOT NULL", String.class))
                .isEqualTo("too large");

        outboxRow(jdbc, "r", "waiting", old);
        assertThat(store.purgeOutbox(old.plusSeconds(1))).isEqualTo(2);
        assertThat(store.outboxPending()).as("a message that was never sent stays").isEqualTo(1);
        jdbc.update("DELETE FROM outbox");
    }

    @Test
    void demoDayOnPostgresMatchesTheInMemoryGolden() {
        Instant noon = Instant.parse("2026-12-01T12:00:00Z");
        Instant later = Instant.parse("2026-12-03T00:00:00Z");
        StoredSpan offline = new StoredSpan(new SpanData("e".repeat(32), "e".repeat(16), null, "chat", "llm",
                TimeSource.toNanos(noon), TimeSource.toNanos(noon) + 1000, "OK", null, Map.of(), null, null, null),
                "offline-eval", "support.answer", "standin-lite", new BigDecimal("5"), noon);
        StoredSpan newer = new StoredSpan(new SpanData("e".repeat(32), "f".repeat(16), null, "chat", "llm",
                TimeSource.toNanos(later), TimeSource.toNanos(later) + 1000, "OK", null, Map.of(), null, null, null),
                "offline-eval", "support.answer", "standin-lite", null, later);
        try (AppInstance demo = AppInstance.start(List.of("postgres"), AppInstance.postgresProperties(demoSchema))) {
            LocalToolkit kit = LocalToolkit.create(Clock.fixed(Instant.parse("2026-12-02T00:00:00Z"),
                    ZoneOffset.UTC), demo.bean(Store.class));
            Map<String, Object> report = kit.demoRunner().run();
            List<String> diffs = Goldens.differences(Goldens.read("demo_day.json"),
                    Goldens.JSON.valueToTree(report), Set.of());
            assertThat(diffs).isEmpty();

            // The windows select in SQL what the in-memory store selects in Java.
            Store pg = demo.bean(Store.class);
            Store memory = new InMemoryStore();
            memory.insertSpans(pg.llmSpansEndingIn(0, Long.MAX_VALUE, new SpanSelector(null, null, null)),
                    Store.OutboxFactory.NONE);
            memory.insertSpans(List.of(offline), Store.OutboxFactory.NONE);
            Optional<Long> newest = pg.latestSpanEndNanos(Long.MAX_VALUE);
            pg.insertSpans(List.of(offline, newer), Store.OutboxFactory.NONE);
            long from = TimeSource.toNanos(Instant.parse("2026-12-01T09:00:00Z"));
            long to = TimeSource.toNanos(Instant.parse("2026-12-01T14:00:00Z"));
            for (SpanSelector sel : List.of(SpanSelector.LIVE, new SpanSelector("support-bot", null, null),
                    new SpanSelector(null, "rag.answer", null), new SpanSelector(null, null, "standin-lite"),
                    new SpanSelector("offline-eval", null, null), new SpanSelector("nobody", null, null))) {
                assertThat(pg.costEndingIn(from, to, sel)).as(sel.toString())
                        .isEqualByComparingTo(memory.costEndingIn(from, to, sel));
                assertThat(ids(pg.llmSpansEndingIn(from, to, sel))).as(sel.toString())
                        .isEqualTo(ids(memory.llmSpansEndingIn(from, to, sel)));
            }
            assertThat(pg.latestSpanEndNanos(Long.MAX_VALUE)).as("an offline run does not move the default window")
                    .isEqualTo(newest).isPresent();
        }
    }
}
