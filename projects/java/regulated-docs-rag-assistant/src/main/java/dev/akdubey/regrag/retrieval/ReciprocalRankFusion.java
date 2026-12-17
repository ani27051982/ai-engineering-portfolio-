package dev.akdubey.regrag.retrieval;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reciprocal Rank Fusion: {@code score(d) = sum over lists of 1 / (k + rank(d))} with 1-based ranks and
 * k = 60 (Cormack, Clarke and Buettcher 2009). It uses ranks only, so BM25 scores and cosine similarities
 * never have to be put on one scale.
 *
 * @author Animesh Kumar Dubey
 */
public final class ReciprocalRankFusion {

    public static final int DEFAULT_K = 60;

    private ReciprocalRankFusion() {
    }

    public static List<Scored> fuse(List<List<Scored>> rankings, int k) {
        Map<String, Double> fused = new HashMap<>();
        for (List<Scored> ranking : rankings) {
            for (int i = 0; i < ranking.size(); i++) {
                fused.merge(ranking.get(i).chunkId(), 1.0 / (k + i + 1), Double::sum);
            }
        }
        List<Scored> out = new ArrayList<>();
        fused.forEach((id, s) -> out.add(new Scored(id, s)));
        out.sort(Comparator.comparingDouble(Scored::score).reversed().thenComparing(Scored::chunkId));
        return out;
    }
}
