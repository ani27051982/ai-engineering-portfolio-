package dev.akdubey.llmgateway.rag;

import com.pgvector.PGvector;
import java.time.OffsetDateTime;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * pgvector store. Tenant isolation is enforced in SQL twice:
 * <ol>
 *   <li>every statement has {@code tenant_id = ?} bound to the caller's tenant, and</li>
 *   <li>each transaction sets {@code app.tenant_id}, which the row-level security policies on
 *       {@code documents} and {@code document_chunks} compare against (effective when the
 *       gateway's database role is not a superuser).</li>
 * </ol>
 * Search orders by cosine distance ({@code <=>}) through the HNSW index.
 *
 * @author Animesh Kumar Dubey
 */
public class PgVectorStore implements VectorStore {

    private final JdbcClient jdbc;
    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate tx;
    private final int efSearch;

    public PgVectorStore(JdbcClient jdbc, JdbcTemplate jdbcTemplate, TransactionTemplate tx, int efSearch) {
        this.jdbc = jdbc;
        this.jdbcTemplate = jdbcTemplate;
        this.tx = tx;
        this.efSearch = efSearch;
    }

    @Override
    public void upsert(String tenantId, String documentId, List<DocumentChunk> chunks) {
        for (DocumentChunk c : chunks) {
            if (!tenantId.equals(c.tenantId())) {
                throw new IllegalArgumentException("chunk tenant does not match partition");
            }
        }
        tx.executeWithoutResult(status -> {
            bindTenant(tenantId);
            jdbc.sql("""
                            INSERT INTO documents (tenant_id, document_id, chunk_count) VALUES (?, ?, ?)
                            ON CONFLICT (tenant_id, document_id)
                            DO UPDATE SET chunk_count = EXCLUDED.chunk_count, updated_at = now()""")
                    .params(tenantId, documentId, chunks.size()).update();
            jdbc.sql("DELETE FROM document_chunks WHERE tenant_id = ? AND document_id = ?")
                    .params(tenantId, documentId).update();
            jdbcTemplate.batchUpdate("""
                            INSERT INTO document_chunks (tenant_id, document_id, chunk_index, content, embedding)
                            VALUES (?, ?, ?, ?, ?)""",
                    chunks.stream().map(c -> new Object[] {tenantId, documentId, c.chunkIndex(), c.text(),
                            new PGvector(c.embedding())}).toList());
        });
    }

    @Override
    public List<ScoredChunk> search(String tenantId, float[] query, int topK, double minScore) {
        if (isZero(query)) {
            return List.of(); // cosine distance is undefined for a zero vector
        }
        PGvector vector = new PGvector(query);
        return tx.execute(status -> {
            bindTenant(tenantId);
            jdbc.sql("SET LOCAL hnsw.ef_search = " + efSearch).update();
            return jdbc.sql("""
                            SELECT document_id, chunk_index, content, 1 - (embedding <=> ?) AS score
                            FROM document_chunks
                            WHERE tenant_id = ?
                            ORDER BY embedding <=> ?
                            LIMIT ?""")
                    .params(vector, tenantId, vector, topK)
                    .query((rs, row) -> new ScoredChunk(new DocumentChunk(tenantId, rs.getString("document_id"),
                            rs.getInt("chunk_index"), rs.getString("content"), null), rs.getDouble("score")))
                    .list()
                    .stream()
                    .filter(s -> !Double.isNaN(s.score()) && s.score() >= minScore)
                    .toList();
        });
    }

    @Override
    public int count(String tenantId) {
        Integer n = tx.execute(status -> {
            bindTenant(tenantId);
            return jdbc.sql("SELECT count(*) FROM document_chunks WHERE tenant_id = ?").param(tenantId)
                    .query(Integer.class).single();
        });
        return n == null ? 0 : n;
    }

    @Override
    public List<DocumentSummary> documents(String tenantId) {
        return tx.execute(status -> {
            bindTenant(tenantId);
            return jdbc.sql("""
                            SELECT document_id, chunk_count, updated_at FROM documents
                            WHERE tenant_id = ? ORDER BY updated_at DESC, document_id LIMIT 1000""")
                    .param(tenantId)
                    .query((rs, row) -> new DocumentSummary(rs.getString("document_id"), rs.getInt("chunk_count"),
                            rs.getObject("updated_at", OffsetDateTime.class).toInstant()))
                    .list();
        });
    }

    /** Transaction-local setting read by the row-level security policies. */
    private void bindTenant(String tenantId) {
        jdbc.sql("SELECT set_config('app.tenant_id', ?, true)").param(tenantId).query(String.class).single();
    }

    private static boolean isZero(float[] v) {
        for (float x : v) {
            if (x != 0f) {
                return false;
            }
        }
        return true;
    }
}
