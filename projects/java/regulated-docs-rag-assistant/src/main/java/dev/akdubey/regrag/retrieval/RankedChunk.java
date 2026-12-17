package dev.akdubey.regrag.retrieval;

import dev.akdubey.regrag.corpus.Chunk;

/**
 * A search hit with its rank and score in each list (null when it was not in that list), its fused (RRF)
 * score and its final 1-based rank. The search debug view shows all of these side by side.
 *
 * @author Animesh Kumar Dubey
 */
public record RankedChunk(
        Chunk chunk,
        int rank,
        double score,
        Integer bm25Rank,
        Double bm25Score,
        Integer denseRank,
        Double denseScore) {
}
