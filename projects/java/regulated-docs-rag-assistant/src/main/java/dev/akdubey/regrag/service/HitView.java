package dev.akdubey.regrag.service;

import dev.akdubey.regrag.retrieval.RankedChunk;

/**
 * A retrieved chunk as the API shows it: final rank and score, and its rank and score in each ranker (null when
 * the chunk was not in that list), so the search debug view can put BM25, dense and fused side by side.
 *
 * @author Animesh Kumar Dubey
 */
public record HitView(
        int rank,
        String chunkId,
        String docId,
        String version,
        String section,
        String heading,
        String title,
        double score,
        RankScore lexical,
        RankScore dense,
        String text) {

    /** Rank and score in one ranker. */
    public record RankScore(int rank, double score) {
    }

    public static HitView of(RankedChunk r) {
        var c = r.chunk();
        return new HitView(r.rank(), c.chunkId(), c.docId(), c.version(), c.section(), c.sectionHeading(), c.title(),
                round(r.score()), r.bm25Rank() == null ? null : new RankScore(r.bm25Rank(), round(r.bm25Score())),
                r.denseRank() == null ? null : new RankScore(r.denseRank(), round(r.denseScore())), c.text());
    }

    static double round(double v) {
        return Math.round(v * 1_000_000) / 1_000_000.0;
    }
}
