package dev.akdubey.llmobs.ingest;

import dev.akdubey.llmobs.store.StoredSpan;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * The Prometheus series of the shared contract, so dashboards work against either implementation:
 * {@code llmobs_spans_ingested_total{app,route,model,status}}, {@code llmobs_spans_rejected_total},
 * {@code llmobs_spans_duplicate_total}, {@code llmobs_llm_latency_seconds{route,model}} (histogram),
 * {@code llmobs_tokens_total{model,direction}}, {@code llmobs_cost_usd_total{app,model}},
 * {@code llmobs_unpriced_spans_total{model}}, {@code llmobs_eval_results_total{evaluator,result}},
 * {@code llmobs_alerts_firing{rule}}, {@code llmobs_ingest_rate_limited_total} and {@code llmobs_outbox_pending}.
 *
 * @author Animesh Kumar Dubey
 */
public final class LlmobsMetrics {

    private static final String NONE = "(none)";

    private final MeterRegistry registry;
    private final Counter rejected;
    private final Counter duplicates;
    private final Counter rateLimited;
    private final Map<String, AtomicInteger> firing = new ConcurrentHashMap<>();

    public LlmobsMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.rejected = Counter.builder("llmobs.spans.rejected").description("Spans rejected by validation")
                .register(registry);
        this.duplicates = Counter.builder("llmobs.spans.duplicate").description("Spans already stored")
                .register(registry);
        this.rateLimited = Counter.builder("llmobs.ingest.rate.limited").description("Batches refused with 429")
                .register(registry);
    }

    public void ingested(StoredSpan s) {
        String app = label(s.app());
        String route = label(s.route());
        String model = label(s.model());
        Counter.builder("llmobs.spans.ingested").tags("app", app, "route", route, "model", model,
                "status", s.span().status()).register(registry).increment();
        if (!s.isLlm()) {
            return;
        }
        Timer.builder("llmobs.llm.latency").tags("route", route, "model", model).publishPercentileHistogram()
                .register(registry).record(Duration.ofNanos(s.endNanos() - s.startNanos()));
        Counter.builder("llmobs.tokens").tags("model", model, "direction", "input").register(registry)
                .increment(s.inputTokens());
        Counter.builder("llmobs.tokens").tags("model", model, "direction", "output").register(registry)
                .increment(s.outputTokens());
        if (s.costUsd() != null) {
            Counter.builder("llmobs.cost.usd").tags("app", app, "model", model).register(registry)
                    .increment(s.costUsd().doubleValue());
        }
    }

    public void unpriced(String model) {
        Counter.builder("llmobs.unpriced.spans").tags("model", label(model)).register(registry).increment();
    }

    public void rejected(int n) {
        rejected.increment(n);
    }

    public void duplicates(int n) {
        duplicates.increment(n);
    }

    public void rateLimited() {
        rateLimited.increment();
    }

    public void evalResult(String evaluator, boolean passed) {
        Counter.builder("llmobs.eval.results").tags("evaluator", evaluator, "result", passed ? "pass" : "fail")
                .register(registry).increment();
    }

    public void judgeCall(String outcome) {
        Counter.builder("llmobs.judge.calls").tags("outcome", outcome).register(registry).increment();
    }

    public void alertFiring(String rule, boolean isFiring) {
        firing.computeIfAbsent(rule, r -> {
            AtomicInteger v = new AtomicInteger();
            Gauge.builder("llmobs.alerts.firing", v, AtomicInteger::get).tag("rule", r).register(registry);
            return v;
        }).set(isFiring ? 1 : 0);
    }

    public void outboxPending(Supplier<Number> pending) {
        // Gauges hold their state weakly; the supplier is referenced nowhere else, so keep it strongly or the
        // gauge reads NaN after the first garbage collection.
        Gauge.builder("llmobs.outbox.pending", pending, p -> p.get().doubleValue()).strongReference(true)
                .register(registry);
    }

    public void batchSize(int spans) {
        DistributionSummary.builder("llmobs.ingest.batch.spans").register(registry).record(spans);
    }

    public MeterRegistry registry() {
        return registry;
    }

    private static String label(String v) {
        return v == null ? NONE : v;
    }
}
