package dev.akdubey.regrag.retrieval;

import dev.akdubey.regrag.corpus.Corpus;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Where chunks are ranked. {@link InMemoryChunkIndex} (own BM25 and an exact cosine scan) is the offline default;
 * {@code PgChunkIndex} uses Postgres full-text search (tsvector, ts_rank_cd, GIN) and pgvector (HNSW). Both rank
 * only chunks of the document versions in {@code allowedVersions} ({@code doc_id:version}).
 *
 * @author Animesh Kumar Dubey
 */
public interface ChunkIndex {

    /** Replaces the whole index with the corpus's chunks and their vectors (chunk id to vector). */
    void rebuild(Corpus corpus, Map<String, float[]> vectors);

    List<Scored> lexical(String query, Set<String> allowedVersions, int limit);

    List<Scored> dense(float[] queryVector, Set<String> allowedVersions, int limit);

    /** For logs and /readyz, e.g. {@code in-memory} or {@code postgres}. */
    String name();
}
