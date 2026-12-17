package dev.akdubey.llmgateway.rag;

/**
 * Record pairing a retrieved document chunk with its similarity score.
 *
 * @author Animesh Kumar Dubey
 */
public record ScoredChunk(DocumentChunk chunk, double score) {
}
