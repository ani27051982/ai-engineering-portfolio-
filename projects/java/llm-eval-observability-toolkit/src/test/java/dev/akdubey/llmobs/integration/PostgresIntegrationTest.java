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
import dev.akdubey.llmobs.store.AlertRecord;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.support.Goldens;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
                .isEqualTo(1);

        JsonNode list = app.get("/v1/traces?status=ERROR").body();
        assertThat(list.get("traces")).hasSize(1);
        assertThat(list.get("traces").get(0).get("trace_id").asText()).isEqualTo(B);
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
        assertThat(store.recordAlertTransition(firing, t, null)).isTrue();
        assertThat(store.recordAlertTransition(firing, t, null)).isFalse();
        assertThat(store.openAlert("it-rule")).isPresent();
        AlertRecord resolved = firing.with("resolved", 0.0, t, t.plusSeconds(60), t.plusSeconds(60));
        assertThat(store.recordAlertTransition(resolved, t.plusSeconds(60), null)).isTrue();
        assertThat(store.openAlert("it-rule")).isEmpty();
        assertThat(app.get("/v1/alerts?state=resolved").body().get("alerts").get(0).get("rule").asText())
                .isEqualTo("it-rule");
    }

    @Test
    void demoDayOnPostgresMatchesTheInMemoryGolden() {
        try (AppInstance demo = AppInstance.start(List.of("postgres"), AppInstance.postgresProperties(demoSchema))) {
            LocalToolkit kit = LocalToolkit.create(Clock.fixed(Instant.parse("2026-12-02T00:00:00Z"),
                    ZoneOffset.UTC), demo.bean(Store.class));
            Map<String, Object> report = kit.demoRunner().run();
            List<String> diffs = Goldens.differences(Goldens.read("demo_day.json"),
                    Goldens.JSON.valueToTree(report), Set.of());
            assertThat(diffs).isEmpty();
        }
    }
}
