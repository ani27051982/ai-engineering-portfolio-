package dev.frauddecisioning.stats;

import dev.frauddecisioning.decision.Decision;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * In-process counters and a latency reservoir of the most recent decisions. Percentiles are
 * computed over that window on read, which is cheap at this size and keeps writes lock light.
 *
 * @author Animesh Kumar Dubey
 */
public class DecisionStats {

    public record LatencySummary(int samples, double p50, double p95, double p99, double max) {
    }

    public record Snapshot(long total, Map<Decision, Long> byDecision, long fallbacks, long idempotentReplays,
                           LatencySummary latencyMs) {
    }

    private final Map<Decision, LongAdder> counts = new EnumMap<>(Decision.class);
    private final LongAdder fallbacks = new LongAdder();
    private final LongAdder replays = new LongAdder();
    private final double[] window;
    private int next;
    private int filled;

    public DecisionStats(int windowSize) {
        for (Decision d : Decision.values()) {
            counts.put(d, new LongAdder());
        }
        this.window = new double[windowSize];
    }

    public void record(Decision decision, double latencyMs, boolean fallbackUsed) {
        counts.get(decision).increment();
        if (fallbackUsed) {
            fallbacks.increment();
        }
        synchronized (window) {
            window[next] = latencyMs;
            next = (next + 1) % window.length;
            filled = Math.min(filled + 1, window.length);
        }
    }

    public void recordIdempotentReplay() {
        replays.increment();
    }

    public Snapshot snapshot() {
        Map<Decision, Long> byDecision = new LinkedHashMap<>();
        long total = 0;
        for (Decision d : Decision.values()) {
            long c = counts.get(d).sum();
            byDecision.put(d, c);
            total += c;
        }
        double[] copy;
        synchronized (window) {
            copy = Arrays.copyOf(window, filled);
        }
        Arrays.sort(copy);
        LatencySummary latency = new LatencySummary(copy.length, percentile(copy, 50), percentile(copy, 95),
                percentile(copy, 99), copy.length == 0 ? 0 : copy[copy.length - 1]);
        return new Snapshot(total, byDecision, fallbacks.sum(), replays.sum(), latency);
    }

    /** Nearest rank percentile over a sorted array, rounded to microseconds. */
    static double percentile(double[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        int rank = (int) Math.ceil(p / 100.0 * sorted.length);
        double v = sorted[Math.max(0, Math.min(sorted.length - 1, rank - 1))];
        return Math.round(v * 1000) / 1000.0;
    }
}
