package dev.akdubey.llmobs.evals;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Process-local judge cache with a size bound (cleared when full; verdicts are cheap to recompute offline).
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryJudgeCache implements JudgeCache {

    private static final int MAX = 50_000;
    private final Map<String, Judge.JudgeVerdict> map = new ConcurrentHashMap<>();

    @Override
    public Optional<Judge.JudgeVerdict> get(String key) {
        return Optional.ofNullable(map.get(key));
    }

    @Override
    public void put(String key, Judge.JudgeVerdict verdict) {
        if (map.size() >= MAX) {
            map.clear();
        }
        map.put(key, verdict);
    }
}
