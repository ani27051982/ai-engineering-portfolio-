package dev.akdubey.regrag.retrieval;

/**
 * One chunk id with a score from one ranker (BM25, cosine similarity or ts_rank_cd), higher is better.
 *
 * @author Animesh Kumar Dubey
 */
public record Scored(String chunkId, double score) {
}
