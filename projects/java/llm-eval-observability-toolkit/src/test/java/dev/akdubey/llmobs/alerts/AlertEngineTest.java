package dev.akdubey.llmobs.alerts;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import dev.akdubey.llmobs.config.AlertRules;
import dev.akdubey.llmobs.config.SharedFiles;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.store.AlertRecord;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.OutboxMessage;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The alert state machine (inactive, pending, firing, resolved), each rule type, replica dedup and the published
 * message.
 *
 * @author Animesh Kumar Dubey
 */
class AlertEngineTest {

    private static final Instant DAY = Instant.parse("2026-12-01T00:00:00Z");
    private final ObjectMapper json = new ObjectMapper();
    private final InMemoryStore store = new InMemoryStore();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private int n;

    private AlertEngine engine(Store s, AlertLock lock, String... ruleYaml) {
        AlertRules rules = AlertRules.load();
        List<AlertRules.Rule> chosen = rules.rules().stream()
                .filter(r -> ruleYaml.length == 0 || List.of(ruleYaml).contains(r.name())).toList();
        return new AlertEngine(new AlertRules(rules.evaluationInterval(), chosen), s, lock,
                new LlmobsMetrics(registry), json, "llmobs-java.alerts.v1");
    }

    private void llm(String app, String route, Instant end, double ms, boolean error, BigDecimal cost) {
        n++;
        long e = TimeSource.toNanos(end);
        SpanData d = new SpanData(String.format("%032x", n), String.format("%016x", n), null, "chat", "llm",
                e - (long) (ms * 1e6), e, error ? "ERROR" : "OK", null,
                Map.of(Attr.APP, app, Attr.ROUTE, route), "p", error ? null : "c", null);
        store.insertSpans(List.of(new StoredSpan(d, app, route, "standin-pro", cost, end)), Store.OutboxFactory.NONE);
    }

    private void verdict(String evaluator, boolean passed, Instant end) {
        n++;
        store.saveEvalResults(List.of(new EvalResult(String.format("%016x", n), String.format("%032x", n), evaluator,
                passed, null, "r", "support-bot", "support.answer", "standin-pro", TimeSource.toNanos(end), end)));
    }

    @Test
    void latencyAlertGoesPendingThenFiringThenResolved() {
        AlertEngine e = engine(store, AlertLock.local(), "support-p95-latency");
        Instant t = DAY.plus(Duration.ofHours(13));
        for (int m = 0; m <= 12; m++) {
            for (int k = 0; k < 3; k++) {
                llm("support-bot", "support.answer", t.plus(Duration.ofMinutes(m)).minusSeconds(10 + k), 4000, false,
                        null);
            }
        }
        assertThat(e.evaluate(t)).extracting(AlertEngine.Transition::to).containsExactly("pending");
        assertThat(e.evaluate(t.plus(Duration.ofMinutes(9)))).isEmpty();
        List<AlertEngine.Transition> fired = e.evaluate(t.plus(Duration.ofMinutes(10)));
        assertThat(fired).extracting(AlertEngine.Transition::to).containsExactly("firing");
        assertThat(fired.getFirst().value()).isEqualTo(4000.0);
        AlertRecord firing = store.alerts("firing", null, 10).getFirst();
        assertThat(firing.startedAt()).isEqualTo(t);
        assertThat(firing.alertId()).isEqualTo(AlertEngine.alertId("support-p95-latency", t));
        assertThat(e.evaluate(t.plus(Duration.ofMinutes(30)))).extracting(AlertEngine.Transition::to)
                .containsExactly("resolved");
        assertThat(store.alerts("resolved", null, 10)).hasSize(1);
        assertThat(store.outboxPending()).isEqualTo(2);
        assertThat(registry.get("llmobs.alerts.firing").tag("rule", "support-p95-latency").gauge().value()).isZero();
    }

    @Test
    void pendingAlertThatClearsIsNeverPublished() {
        AlertEngine e = engine(store, AlertLock.local(), "support-p95-latency");
        Instant t = DAY.plus(Duration.ofHours(2));
        for (int k = 0; k < 3; k++) {
            llm("support-bot", "support.answer", t.minusSeconds(k + 1), 3000, false, null);
        }
        e.evaluate(t);
        assertThat(store.alerts("pending", null, 10)).hasSize(1);
        assertThat(e.evaluate(t.plus(Duration.ofMinutes(16)))).extracting(AlertEngine.Transition::to)
                .containsExactly("inactive");
        assertThat(store.alerts(null, null, 10)).isEmpty();
        assertThat(store.outboxPending()).isZero();
    }

    @Test
    void minRequestsGuardsAgainstTinySamples() {
        AlertEngine e = engine(store, AlertLock.local(), "support-p95-latency", "invoice-error-rate");
        Instant t = DAY.plus(Duration.ofHours(3));
        llm("support-bot", "support.answer", t.minusSeconds(5), 9000, false, null);
        llm("invoice-extractor", "extract.invoice", t.minusSeconds(5), 100, true, null);
        assertThat(e.evaluate(t)).isEmpty();
        assertThat(e.condition(rule("support-p95-latency"), t).value()).isNull();
    }

    @Test
    void errorRateDailyCostPiiAndPassRateDropRules() {
        Instant t = DAY.plus(Duration.ofHours(9));
        for (int k = 0; k < 4; k++) {
            llm("invoice-extractor", "extract.invoice", t.minusSeconds(60 * k + 1), 120, k < 2, null);
        }
        AlertEngine.Condition err = engine(store, AlertLock.local()).condition(rule("invoice-error-rate"), t);
        assertThat(err.value()).isEqualTo(0.5);
        assertThat(err.breached()).isTrue();

        llm("docs-assistant", "rag.answer", DAY.plus(Duration.ofHours(1)), 1000, false, new BigDecimal("0.10"));
        llm("docs-assistant", "rag.answer", DAY.plus(Duration.ofHours(8)), 1000, false, new BigDecimal("0.12"));
        llm("docs-assistant", "rag.answer", DAY.minusSeconds(60), 1000, false, new BigDecimal("5"));
        llm("docs-assistant", "rag.answer", DAY, 1000, false, new BigDecimal("7"));
        AlertEngine.Condition cost = engine(store, AlertLock.local()).condition(rule("docs-assistant-daily-budget"), t);
        assertThat(cost.value()).isEqualTo(0.22);
        assertThat(cost.breached()).isTrue();
        // At exactly 24:00 the new day's window is empty, so the budget alert resolves at midnight.
        assertThat(engine(store, AlertLock.local()).condition(rule("docs-assistant-daily-budget"),
                DAY.plus(Duration.ofDays(1))).value()).isEqualTo(0.0);

        verdict("pii_leak", false, t.minusSeconds(30));
        assertThat(engine(store, AlertLock.local()).condition(rule("pii-leak"), t).breached()).isTrue();

        for (int k = 0; k < 12; k++) {
            verdict("llm_judge", true, t.minus(Duration.ofHours(5)).plusSeconds(k));
            verdict("llm_judge", k % 2 == 0, t.minusSeconds(60 + k));
        }
        AlertEngine.Condition drop = engine(store, AlertLock.local()).condition(rule("judge-pass-rate-drop"), t);
        assertThat(drop.value()).isEqualTo(0.5);
        assertThat(drop.breached()).isTrue();
    }

    @Test
    void twoReplicasPublishEachTransitionOnce() {
        AlertLock shared = AlertLock.local();
        AlertEngine a = engine(store, shared, "pii-leak");
        AlertEngine b = engine(store, shared, "pii-leak");
        Instant t = DAY.plus(Duration.ofHours(11));
        verdict("pii_leak", false, t.minusSeconds(10));
        a.evaluate(t);
        b.evaluate(t);
        assertThat(store.outboxPending()).isEqualTo(1);
        // Without the lock, the store's unique (alert id, state) still prevents a second event.
        AlertRecord firing = store.alerts("firing", null, 1).getFirst();
        assertThat(store.recordAlertTransition(firing, t, null)).isFalse();
    }

    @Test
    void localLockGrantsEachTransitionOnce() {
        AlertLock lock = AlertLock.local();
        assertThat(lock.tryAcquire("pii-leak", "firing", "a1")).isTrue();
        assertThat(lock.tryAcquire("pii-leak", "firing", "a1")).isFalse();
        assertThat(lock.tryAcquire("pii-leak", "resolved", "a1")).isTrue();
    }

    @Test
    void publishedMessageFollowsTheAlertSchema() throws Exception {
        AlertEngine e = engine(store, AlertLock.local(), "pii-leak");
        Instant t = DAY.plus(Duration.ofHours(11));
        verdict("pii_leak", false, t.minusSeconds(10));
        e.evaluate(t);
        List<OutboxMessage> msgs = new ArrayList<>();
        store.relayOutbox(10, batch -> {
            msgs.addAll(batch);
            return batch;
        });
        var schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
                .getSchema(SharedFiles.json("schemas/alert.v1.schema.json"));
        assertThat(schema.validate(json.readTree(msgs.getFirst().payload()))).isEmpty();
        assertThat(msgs.getFirst().key()).isEqualTo("pii-leak");
    }

    private static AlertRules.Rule rule(String name) {
        return AlertRules.load().rules().stream().filter(r -> r.name().equals(name)).findFirst().orElseThrow();
    }
}
