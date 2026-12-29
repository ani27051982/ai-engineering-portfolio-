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
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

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

    private AlertEngine engine(Store s, String... ruleYaml) {
        AlertRules rules = AlertRules.load();
        List<AlertRules.Rule> chosen = rules.rules().stream()
                .filter(r -> ruleYaml.length == 0 || List.of(ruleYaml).contains(r.name())).toList();
        return new AlertEngine(new AlertRules(rules.evaluationInterval(), chosen), s,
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
        AlertEngine e = engine(store, "support-p95-latency");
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
        AlertEngine e = engine(store, "support-p95-latency");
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
        AlertEngine e = engine(store, "support-p95-latency", "invoice-error-rate");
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
        AlertEngine.Condition err = engine(store).condition(rule("invoice-error-rate"), t);
        assertThat(err.value()).isEqualTo(0.5);
        assertThat(err.breached()).isTrue();

        llm("docs-assistant", "rag.answer", DAY.plus(Duration.ofHours(1)), 1000, false, new BigDecimal("0.10"));
        llm("docs-assistant", "rag.answer", DAY.plus(Duration.ofHours(8)), 1000, false, new BigDecimal("0.12"));
        llm("docs-assistant", "rag.answer", DAY.minusSeconds(60), 1000, false, new BigDecimal("5"));
        llm("docs-assistant", "rag.answer", DAY, 1000, false, new BigDecimal("7"));
        AlertEngine.Condition cost = engine(store).condition(rule("docs-assistant-daily-budget"), t);
        assertThat(cost.value()).isEqualTo(0.22);
        assertThat(cost.breached()).isTrue();
        // At exactly 24:00 the new day's window is empty, so the budget alert resolves at midnight.
        assertThat(engine(store).condition(rule("docs-assistant-daily-budget"),
                DAY.plus(Duration.ofDays(1))).value()).isEqualTo(0.0);

        verdict("pii_leak", false, t.minusSeconds(30));
        assertThat(engine(store).condition(rule("pii-leak"), t).breached()).isTrue();

        for (int k = 0; k < 12; k++) {
            verdict("llm_judge", true, t.minus(Duration.ofHours(5)).plusSeconds(k));
            verdict("llm_judge", k % 2 == 0, t.minusSeconds(60 + k));
        }
        AlertEngine.Condition drop = engine(store).condition(rule("judge-pass-rate-drop"), t);
        assertThat(drop.value()).isEqualTo(0.5);
        assertThat(drop.breached()).isTrue();
    }

    @Test
    void twoReplicasPublishEachTransitionOnce() {
        AlertEngine a = engine(store, "pii-leak");
        AlertEngine b = engine(store, "pii-leak");
        Instant t = DAY.plus(Duration.ofHours(11));
        verdict("pii_leak", false, t.minusSeconds(10));
        a.evaluate(t);
        b.evaluate(t);
        assertThat(store.outboxPending()).isEqualTo(1);
        // A replica that still believes the rule is inactive changes nothing.
        AlertRecord firing = store.alerts("firing", null, 1).getFirst();
        assertThat(store.transitionAlert(null, firing, t, null)).isFalse();
        assertThat(store.transitionAlert("pending", firing, t, null)).isFalse();
    }

    @Test
    void aFailedWriteIsMadeUpForAtTheNextEvaluation() {
        FailingStore flaky = new FailingStore();
        AlertEngine e = engine(flaky.proxy, "pii-leak");
        Instant t = DAY.plus(Duration.ofHours(11));
        verdict("pii_leak", false, t.minusSeconds(10));
        flaky.failNext = true;
        assertThat(e.evaluate(t)).as("nothing was stored, so nothing is reported").isEmpty();
        assertThat(store.outboxPending()).isZero();
        assertThat(e.evaluate(t.plusSeconds(60))).extracting(AlertEngine.Transition::to).containsExactly("firing");
        assertThat(store.outboxPending()).isEqualTo(1);
        flaky.failNext = true;
        assertThat(e.evaluate(t.plus(Duration.ofHours(2)))).isEmpty();
        assertThat(store.alerts("firing", null, 10)).hasSize(1);
        assertThat(e.evaluate(t.plus(Duration.ofHours(2)).plusSeconds(60))).extracting(AlertEngine.Transition::to)
                .containsExactly("resolved");
        assertThat(store.outboxPending()).isEqualTo(2);
    }

    /** The in-memory store behind a proxy whose next transition write fails like a short database outage. */
    private final class FailingStore {
        private boolean failNext;
        private Runnable beforeWrite;
        private Runnable afterSpans;
        private final Store proxy = (Store) Proxy.newProxyInstance(Store.class.getClassLoader(),
                new Class<?>[] {Store.class}, (p, method, args) -> {
                    if (Set.of("transitionAlert", "updateAlertValue").contains(method.getName())) {
                        if (failNext) {
                            failNext = false;
                            throw new DataAccessResourceFailureException("connection refused");
                        }
                        if (beforeWrite != null) {
                            Runnable r = beforeWrite;
                            beforeWrite = null;
                            r.run();
                        }
                    }
                    try {
                        Object result = method.invoke(store, args);
                        if ("llmSpansEndingIn".equals(method.getName()) && afterSpans != null) {
                            Runnable r = afterSpans;
                            afterSpans = null;
                            r.run();
                        }
                        return result;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Test
    void aSlowReplicaDoesNotTakeBackAFasterOnesTransition() {
        Instant t = DAY.plus(Duration.ofHours(13));
        for (int k = 0; k < 40; k++) {
            llm("support-bot", "support.answer", t.minus(Duration.ofMinutes(14)).plusSeconds(k * 40L), 4000, false,
                    null);
        }
        AlertEngine fast = engine(store, "support-p95-latency");
        FailingStore slowStore = new FailingStore();
        AlertEngine slow = engine(slowStore.proxy, "support-p95-latency");
        fast.evaluate(t);
        // The slow one reads "pending" at minute 9; the fast one fires before the slow one writes its running value.
        slowStore.beforeWrite = () -> assertThat(fast.evaluate(t.plus(Duration.ofMinutes(10))))
                .extracting(AlertEngine.Transition::to).containsExactly("firing");
        slow.evaluate(t.plus(Duration.ofMinutes(9)));
        assertThat(store.openAlert("support-p95-latency").orElseThrow().state()).isEqualTo("firing");
        assertThat(store.openAlert("support-p95-latency").orElseThrow().firedAt()).isNotNull();
        // The slow one reads "firing"; the fast one resolves before the slow one writes.
        slowStore.beforeWrite = () -> assertThat(fast.evaluate(t.plus(Duration.ofHours(2))))
                .extracting(AlertEngine.Transition::to).containsExactly("resolved");
        slow.evaluate(t.plus(Duration.ofMinutes(12)));
        assertThat(store.openAlert("support-p95-latency")).isEmpty();
        assertThat(store.outboxPending()).isEqualTo(2);
        // The slow one still measures the old window while the fast one opens and clears an alert: no second one.
        fast.evaluate(t.plus(Duration.ofMinutes(11)));
        slowStore.afterSpans = () -> fast.evaluate(t.plus(Duration.ofHours(3)));
        assertThat(slow.evaluate(t.plus(Duration.ofMinutes(12)))).isEmpty();
        assertThat(store.openAlert("support-p95-latency")).isEmpty();
    }

    @Test
    void everyReplicaShowsTheStoredStateInItsGauge() {
        SimpleMeterRegistry other = new SimpleMeterRegistry();
        AlertEngine a = engine(store, "pii-leak");
        AlertEngine b = new AlertEngine(a.rules(), store, new LlmobsMetrics(other), json, null);
        Instant t = DAY.plus(Duration.ofHours(11));
        verdict("pii_leak", false, t.minusSeconds(10));
        a.evaluate(t);
        b.evaluate(t);
        assertThat(registry.get("llmobs.alerts.firing").tag("rule", "pii-leak").gauge().value()).isEqualTo(1);
        assertThat(other.get("llmobs.alerts.firing").tag("rule", "pii-leak").gauge().value()).isEqualTo(1);
        b.evaluate(t.plus(Duration.ofHours(2)));
        a.evaluate(t.plus(Duration.ofHours(2)));
        assertThat(registry.get("llmobs.alerts.firing").tag("rule", "pii-leak").gauge().value()).isZero();
        assertThat(other.get("llmobs.alerts.firing").tag("rule", "pii-leak").gauge().value()).isZero();
    }

    @Test
    void offlineRunsDoNotCountInLiveRules() {
        Instant t = DAY.plus(Duration.ofHours(5));
        for (int k = 0; k < 5; k++) {
            llm("offline-eval", "support.answer", t.minusSeconds(k + 1), 60_000, false, null);
        }
        assertThat(engine(store).condition(rule("support-p95-latency"), t).value()).isNull();
        n++;
        store.saveEvalResults(List.of(new EvalResult(String.format("%016x", n), String.format("%032x", n), "pii_leak",
                false, null, "r", "offline-eval", "support.answer", "standin-pro", TimeSource.toNanos(t), t)));
        assertThat(engine(store).condition(rule("pii-leak"), t).breached()).isFalse();
    }

    @Test
    void publishedMessageFollowsTheAlertSchema() throws Exception {
        AlertEngine e = engine(store, "pii-leak");
        Instant t = DAY.plus(Duration.ofHours(11));
        verdict("pii_leak", false, t.minusSeconds(10));
        e.evaluate(t);
        List<OutboxMessage> msgs = new ArrayList<>();
        store.relayOutbox(10, batch -> {
            msgs.addAll(batch);
            return Store.Relayed.published(batch);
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
