package dev.akdubey.llmobs.evals;

import dev.akdubey.llmobs.config.EvaluatorSettings;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Online evaluation of live traffic. For each stored llm span with a route it decides by trace-id hash whether the
 * route's sample rate selects the trace, runs the route's evaluators and stores the verdicts (idempotent on span
 * id and evaluator). Spans with status ERROR are not evaluated: they have no completion to judge, and the error
 * rate already counts them. Used in-process (Kafka off) and by the Kafka consumer group (Kafka on).
 *
 * @author Animesh Kumar Dubey
 */
public final class OnlineEvaluator {

    private static final Logger log = LoggerFactory.getLogger(OnlineEvaluator.class);

    private final Evaluators evaluators;
    private final Store store;
    private final LlmobsMetrics metrics;
    private final Clock clock;

    public OnlineEvaluator(Evaluators evaluators, Store store, LlmobsMetrics metrics, Clock clock) {
        this.evaluators = evaluators;
        this.store = store;
        this.metrics = metrics;
        this.clock = clock;
    }

    /** True when the span is an llm call that this evaluator would evaluate. */
    public boolean applies(StoredSpan s) {
        // llm spans with a route that did not fail (docs/contract.md, Clarifications); sampled per trace.
        if (!s.isLlm() || s.route() == null || s.isError()) {
            return false;
        }
        EvaluatorSettings.Route route = evaluators.settings().route(s.route());
        return Sampler.sampled(s.traceId(), route.sampleRate());
    }

    /** Evaluates and stores what is not stored yet; returns all results (empty when the span is not sampled). */
    public List<EvalResult> evaluate(StoredSpan s) {
        if (!applies(s)) {
            return List.of();
        }
        EvaluatorSettings.Route route = evaluators.settings().route(s.route());
        EvalInput in = input(s);
        List<EvalResult> results = new ArrayList<>();
        for (String name : route.evaluators()) {
            if (!hasInput(name, s)) {
                continue;
            }
            try {
                evaluators.evaluate(name, in).ifPresent(v -> results.add(new EvalResult(s.spanId(), s.traceId(), name,
                        v.passed(), v.score(), v.reason(), s.app(), s.route(), s.model(), s.endNanos(),
                        clock.instant())));
            } catch (JudgeUnavailableException e) {
                // Not the completion's fault: no verdict instead of a failed one, and the other verdicts are kept.
                metrics.judgeUnavailable();
                log.warn("no judge verdict span_id={} trace_id={} error={}", s.spanId(), s.traceId(), e.getMessage());
            }
        }
        // A redelivered span stores nothing and counts nothing.
        store.saveEvalResults(results).forEach(r -> metrics.evalResult(r.evaluator(), r.passed()));
        long failed = results.stream().filter(r -> !r.passed()).count();
        if (failed > 0) {
            log.info("online evals span_id={} trace_id={} route={} evaluated={} failed={}", s.spanId(), s.traceId(),
                    s.route(), results.size(), failed);
        }
        return results;
    }

    /** A span without a completion (the app does not export texts) can only be judged on what else it carries. */
    private static boolean hasInput(String evaluator, StoredSpan s) {
        return s.span().completion() != null || "latency_slo".equals(evaluator)
                || "pii_leak".equals(evaluator) && s.span().attributes().containsKey(Attr.REDACTIONS_COMPLETION);
    }

    public List<EvalResult> evaluateAll(List<StoredSpan> spans) {
        List<EvalResult> out = new ArrayList<>();
        spans.forEach(s -> out.addAll(evaluate(s)));
        return out;
    }

    /** What the evaluators see of a stored span. */
    public static EvalInput input(StoredSpan s) {
        List<String> docs = s.span().retrievedContext();
        Object redacted = s.span().attributes().get(Attr.REDACTIONS_COMPLETION);
        return new EvalInput(s.route(), s.span().prompt(), s.span().completion(), docs, s.durationMs(),
                redacted instanceof Number n ? n.longValue() : 0L, docs != null && docs.isEmpty(), null);
    }
}
