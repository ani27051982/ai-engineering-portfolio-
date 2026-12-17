package dev.akdubey.regrag.eval;

import java.util.Collection;
import java.util.List;
import java.util.Set;

/**
 * The metric formulas of {@code data/SPEC.md}, binary relevance. Pure functions, so they are unit tested on
 * hand-worked examples and both builds compute the same numbers from the same rankings.
 *
 * @author Animesh Kumar Dubey
 */
public final class Metrics {

    private Metrics() {
    }

    /** |relevant in top k| / |relevant|. */
    public static double recallAtK(List<String> ranked, Set<String> relevant, int k) {
        if (relevant.isEmpty()) {
            return 0;
        }
        return hits(ranked, relevant, k) / (double) relevant.size();
    }

    /** |relevant in top k| / k. */
    public static double precisionAtK(List<String> ranked, Set<String> relevant, int k) {
        return hits(ranked, relevant, k) / (double) k;
    }

    /** 1 / rank of the first relevant chunk in the top {@code depth}, 0 if none. */
    public static double reciprocalRank(List<String> ranked, Set<String> relevant, int depth) {
        for (int i = 0; i < Math.min(depth, ranked.size()); i++) {
            if (relevant.contains(ranked.get(i))) {
                return 1.0 / (i + 1);
            }
        }
        return 0;
    }

    /** DCG@k / ideal DCG@k with gain 1 / log2(rank + 1). */
    public static double ndcgAtK(List<String> ranked, Set<String> relevant, int k) {
        double dcg = 0;
        for (int i = 0; i < Math.min(k, ranked.size()); i++) {
            if (relevant.contains(ranked.get(i))) {
                dcg += 1 / log2(i + 2);
            }
        }
        double ideal = 0;
        for (int i = 0; i < Math.min(k, relevant.size()); i++) {
            ideal += 1 / log2(i + 2);
        }
        return ideal == 0 ? 0 : dcg / ideal;
    }

    /** Nearest-rank percentile of a list of values (p in 0..100). */
    public static double percentile(Collection<Double> values, double p) {
        if (values.isEmpty()) {
            return 0;
        }
        List<Double> sorted = values.stream().sorted().toList();
        int rank = (int) Math.ceil(p / 100.0 * sorted.size());
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, rank - 1)));
    }

    public static double ratio(double num, double den) {
        return den == 0 ? 0 : num / den;
    }

    public static double round4(double v) {
        return Math.round(v * 10000) / 10000.0;
    }

    private static int hits(List<String> ranked, Set<String> relevant, int k) {
        int n = 0;
        for (int i = 0; i < Math.min(k, ranked.size()); i++) {
            if (relevant.contains(ranked.get(i))) {
                n++;
            }
        }
        return n;
    }

    private static double log2(double x) {
        return Math.log(x) / Math.log(2);
    }
}
