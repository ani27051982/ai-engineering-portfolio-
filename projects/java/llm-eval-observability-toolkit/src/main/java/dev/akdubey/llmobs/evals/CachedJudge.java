package dev.akdubey.llmobs.evals;

import dev.akdubey.llmobs.sdk.Units;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A judge with a verdict cache keyed by SHA-256 of (judge id, rubric, prompt, documents, completion, expected refusal). Error
 * verdicts are not cached, so a transient provider failure is retried next time.
 *
 * @author Animesh Kumar Dubey
 */
public final class CachedJudge implements Judge {

    private static final String SEP = "\u001f";

    private final Judge delegate;
    private final JudgeCache cache;
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong misses = new AtomicLong();

    public CachedJudge(Judge delegate, JudgeCache cache) {
        this.delegate = delegate;
        this.cache = cache;
    }

    @Override
    public String id() {
        return delegate.id();
    }

    public static String key(String judgeId, String rubric, String prompt, List<String> documents, String completion,
                             boolean expectRefusal) {
        String docs = documents == null ? "" : String.join(SEP, documents);
        // The expected-refusal flag is part of the key: the stand-in scores the same refusal 4 where a refusal is
        // expected and 2 where an answer is, so one cached verdict must not serve both cases.
        return Units.sha256Hex(String.join(SEP, judgeId, String.valueOf(rubric), String.valueOf(prompt), docs,
                String.valueOf(completion), Boolean.toString(expectRefusal)));
    }

    @Override
    public JudgeVerdict judge(String rubric, String prompt, List<String> documents, String completion,
                              boolean expectRefusal) {
        String key = key(id(), rubric, prompt, documents, completion, expectRefusal);
        JudgeVerdict cached = cache.get(key).orElse(null);
        if (cached != null) {
            hits.incrementAndGet();
            return cached;
        }
        misses.incrementAndGet();
        JudgeVerdict v = delegate.judge(rubric, prompt, documents, completion, expectRefusal);
        if (!v.error()) {
            cache.put(key, v);
        }
        return v;
    }

    public long hits() {
        return hits.get();
    }

    public long misses() {
        return misses.get();
    }
}
