package dev.akdubey.llmobs.evals;

import static dev.akdubey.llmobs.support.TestSpans.T0;
import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.llm;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.EvaluatorSettings;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import dev.akdubey.llmobs.support.TestSpans;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

/**
 * Online evaluation when something is down: the in-process worker waits for the store, and a judge that does not
 * answer costs its own verdict only.
 *
 * @author Animesh Kumar Dubey
 */
class BackgroundEvaluationTest {

    /** Sampled at rate 0.5 (docs/contract.md, the example trace id). */
    private static final String T = "4bf92f3577b34da6a3ce929d0e0e4736";
    private final InMemoryStore store = new InMemoryStore();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final LlmobsMetrics metrics = new LlmobsMetrics(registry);
    private final EvaluatorSettings settings = EvaluatorSettings.load();
    private final Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
    private final Collector collector = new Collector(store, new SpanValidator(), PriceTable.load(), metrics,
            new ObjectMapper(), clock, null);

    private Store failing(int times, AtomicInteger writes) {
        return (Store) Proxy.newProxyInstance(Store.class.getClassLoader(), new Class<?>[] {Store.class},
                (p, method, args) -> {
                    if ("saveEvalResults".equals(method.getName()) && writes.incrementAndGet() <= times) {
                        throw new DataAccessResourceFailureException("connection refused");
                    }
                    try {
                        return method.invoke(store, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Test
    void theWorkerWaitsForTheStoreInsteadOfDroppingTheSpans() throws Exception {
        AtomicInteger writes = new AtomicInteger();
        OnlineEvaluator online = new OnlineEvaluator(new Evaluators(settings, new StandInJudge(settings)),
                failing(6, writes), metrics, clock);
        collector.setListener(new BackgroundEvaluation(online, Duration.ofMillis(1)));
        collector.ingest(batch(
                llm(T, TestSpans.hex(1, 16), null, "extract.invoice", "standin-pro", 0, 10, "{}"),
                llm(T, TestSpans.hex(2, 16), null, "extract.invoice", "standin-pro", 0, 10, "{}")), "c");
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (writes.get() < 8 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        Thread.sleep(20);
        assertThat(store.evalResultsForTrace(T)).extracting(EvalResult::spanId).contains(TestSpans.hex(1, 16),
                TestSpans.hex(2, 16));
    }

    @Test
    void aJudgeThatStaysDownLeavesNoVerdictAndKeepsTheOthers() {
        Judge down = new Judge() {
            public String id() {
                return "down";
            }

            public JudgeVerdict judge(String r, String p, List<String> d, String c, boolean e) {
                throw new JudgeUnavailableException("503", null);
            }
        };
        OnlineEvaluator online = new OnlineEvaluator(new Evaluators(settings, new CountingJudge(down, metrics)), store,
                metrics, clock);
        collector.setListener(online::evaluateAll);
        collector.ingest(batch(llm(T, TestSpans.hex(1, 16), null, "support.answer", "standin-pro", 0, 10,
                "Your order shipped.")), "c");
        assertThat(store.evalResultsForTrace(T)).extracting(EvalResult::evaluator)
                .contains("refusal", "latency_slo").doesNotContain("llm_judge");
        assertThat(registry.get("llmobs.judge.unavailable").counter().count()).isEqualTo(1);
        assertThat(registry.get("llmobs.judge.calls").tag("outcome", "unavailable").counter().count()).isEqualTo(1);
    }

    @Test
    void withoutACompletionOnlyTheLatencyIsJudged() {
        OnlineEvaluator online = new OnlineEvaluator(new Evaluators(settings, new StandInJudge(settings)), store,
                metrics, clock);
        collector.setListener(online::evaluateAll);
        collector.ingest(batch(llm(T, TestSpans.hex(1, 16), null, "support.answer", "standin-pro", 0, 10, null)), "c");
        assertThat(store.evalResultsForTrace(T)).extracting(EvalResult::evaluator).containsExactly("latency_slo");
    }

    @Test
    void aRedeliveredSpanKeepsItsVerdictsAndCountsNothing() {
        OnlineEvaluator online = new OnlineEvaluator(new Evaluators(settings, new StandInJudge(settings)), store,
                metrics, clock);
        collector.ingest(batch(llm(T, TestSpans.hex(1, 16), null, "support.answer", "standin-pro", 0, 10, null)), "c");
        StoredSpan span = store.span(TestSpans.hex(1, 16)).orElseThrow();
        online.evaluate(span);
        online.evaluate(span);
        assertThat(registry.get("llmobs.eval.results").tag("evaluator", "latency_slo").counter().count()).isEqualTo(1);
    }
}
