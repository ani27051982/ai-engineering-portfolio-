package dev.akdubey.llmgateway.rag;

public record ScoredChunk(DocumentChunk chunk, double score) {
}
