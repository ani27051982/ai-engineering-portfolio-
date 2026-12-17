package dev.akdubey.llmgateway.rag;

import java.util.List;

/**
 * Tenant-partitioned vector store. Every method takes the tenant id explicitly
 * so callers cannot express a cross-tenant query.
 *
 * @author Animesh Kumar Dubey
 */
public interface VectorStore {

    /** Replaces all chunks of {@code documentId} for {@code tenantId}. */
    void upsert(String tenantId, String documentId, List<DocumentChunk> chunks);

    List<ScoredChunk> search(String tenantId, float[] query, int topK, double minScore);

    int count(String tenantId);

    /** The tenant's documents, most recently ingested first. */
    List<DocumentSummary> documents(String tenantId);
}
