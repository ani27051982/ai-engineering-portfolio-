package dev.akdubey.llmgateway.rag;

import java.time.Instant;

/**
 * One ingested document of a tenant, as listed by {@code GET /v1/tenants/{id}/documents}.
 *
 * @param chunks    number of chunks the document was split into
 * @param updatedAt when the document was last ingested
 *
 * @author Animesh Kumar Dubey
 */
public record DocumentSummary(String documentId, int chunks, Instant updatedAt) {
}
