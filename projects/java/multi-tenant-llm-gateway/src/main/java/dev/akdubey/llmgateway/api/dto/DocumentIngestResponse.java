package dev.akdubey.llmgateway.api.dto;

/**
 * Response record for a document ingest: tenant id, document id and chunk
 * count.
 *
 * @author Animesh Kumar Dubey
 */
public record DocumentIngestResponse(String tenantId, String documentId, int chunks) {
}
