package dev.akdubey.llmgateway.rag;

/**
 * Record for one tenant document chunk with its index, text and embedding.
 *
 * @author Animesh Kumar Dubey
 */
public record DocumentChunk(String tenantId, String documentId, int chunkIndex, String text, float[] embedding) {
}
