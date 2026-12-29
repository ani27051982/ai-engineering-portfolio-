package dev.akdubey.llmobs.evals;

import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import java.util.List;

/**
 * Counts the judge's answers in {@code llmobs_judge_calls_total{outcome}}: ok, error (malformed twice) or unavailable.
 * Sits behind the cache, so a cached verdict is not a call.
 *
 * @author Animesh Kumar Dubey
 */
public final class CountingJudge implements Judge {

    private final Judge delegate;
    private final LlmobsMetrics metrics;

    public CountingJudge(Judge delegate, LlmobsMetrics metrics) {
        this.delegate = delegate;
        this.metrics = metrics;
    }

    @Override
    public String id() {
        return delegate.id();
    }

    @Override
    public JudgeVerdict judge(String rubric, String prompt, List<String> documents, String completion,
                              boolean expectRefusal) {
        try {
            JudgeVerdict v = delegate.judge(rubric, prompt, documents, completion, expectRefusal);
            metrics.judgeCall(v.error() ? "error" : "ok");
            return v;
        } catch (JudgeUnavailableException e) {
            metrics.judgeCall("unavailable");
            throw e;
        }
    }
}
