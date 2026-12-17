package dev.akdubey.llmobs.evals;

import dev.akdubey.llmobs.sdk.Units;

/**
 * Deterministic per-trace sampling: a trace is sampled when {@code unit(trace_id) < rate}, so every collector
 * replica and both implementations make the same decision, and a trace is evaluated whole or not at all.
 *
 * @author Animesh Kumar Dubey
 */
public final class Sampler {

    private Sampler() {
    }

    public static boolean sampled(String traceId, double rate) {
        if (rate <= 0) {
            return false;
        }
        return rate >= 1 || Units.unit(traceId) < rate;
    }
}
