package dev.akdubey.regrag.store;

import com.pgvector.PGvector;
import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.Corpus;
import dev.akdubey.regrag.retrieval.ChunkIndex;
import dev.akdubey.regrag.retrieval.Scored;
import dev.akdubey.regrag.text.Tokenizer;
import java.sql.Date;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Chunk ranking inside Postgres. Lexical: the generated {@code tsvector} column with a GIN index, an OR query of
 * the question's terms and {@code ts_rank_cd} (cover density). Dense: pgvector cosine distance over an HNSW index,
 * with {@code hnsw.ef_search} raised for the transaction so the version filter still leaves enough candidates.
 *
 * <p>Postgres full-text ranking is not BM25, so rankings differ a little from the in-memory index; the eval numbers
 * in the README come from the in-memory index, which follows the shared specification exactly.
 *
 * @author Animesh Kumar Dubey
 */
public final class PgChunkIndex implements ChunkIndex {

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final int efSearch;

    public PgChunkIndex(JdbcTemplate jdbc, TransactionTemplate tx, int efSearch) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.efSearch = efSearch;
    }

    @Override
    public void rebuild(Corpus corpus, Map<String, float[]> vectors) {
        tx.executeWithoutResult(status -> {
            jdbc.update("DELETE FROM chunks");
            List<Object[]> rows = new ArrayList<>();
            for (Chunk c : corpus.chunks()) {
                rows.add(new Object[] {c.chunkId(), c.docId(), c.version(), c.section(), c.n(), c.title(),
                        c.sectionHeading(), c.text(), Date.valueOf(c.effectiveDate()),
                        new PGvector(vectors.get(c.chunkId()))});
            }
            jdbc.batchUpdate("""
                    INSERT INTO chunks (chunk_id, doc_id, version, section, n, title, heading, body, effective_date,
                                        embedding)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, rows);
        });
    }

    @Override
    public List<Scored> lexical(String query, Set<String> allowedVersions, int limit) {
        // Terms are [a-z0-9]+ only, so joining them with | is a safe tsquery; stopwords are dropped by Postgres.
        String tsquery = Tokenizer.termSet(query).stream().collect(Collectors.joining(" | "));
        if (tsquery.isEmpty()) {
            return List.of();
        }
        return jdbc.query("""
                SELECT chunk_id, ts_rank_cd(tsv, q) AS score
                FROM chunks, to_tsquery('english', ?) q
                WHERE tsv @@ q AND (doc_id || ':' || version) = ANY (?)
                ORDER BY score DESC, chunk_id
                LIMIT ?
                """, (rs, i) -> new Scored(rs.getString(1), rs.getDouble(2)), tsquery,
                allowedVersions.toArray(String[]::new), limit);
    }

    @Override
    public List<Scored> dense(float[] queryVector, Set<String> allowedVersions, int limit) {
        return tx.execute(status -> {
            jdbc.execute("SET LOCAL hnsw.ef_search = " + efSearch);
            return jdbc.query("""
                    SELECT chunk_id, 1 - (embedding <=> ?) AS score
                    FROM chunks
                    WHERE (doc_id || ':' || version) = ANY (?)
                    ORDER BY embedding <=> ?, chunk_id
                    LIMIT ?
                    """, (rs, i) -> new Scored(rs.getString(1), rs.getDouble(2)), new PGvector(queryVector),
                    allowedVersions.toArray(String[]::new), new PGvector(queryVector), limit)
                    .stream().filter(s -> s.score() > 0).toList();
        });
    }

    public long count() {
        Long n = jdbc.queryForObject("SELECT count(*) FROM chunks", Long.class);
        return n == null ? 0 : n;
    }

    @Override
    public String name() {
        return "postgres";
    }
}
