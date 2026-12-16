package dev.akdubey.llmgateway.rag;

public record DocumentChunk(String tenantId, String documentId, int chunkIndex, String text, float[] embedding) {
}
