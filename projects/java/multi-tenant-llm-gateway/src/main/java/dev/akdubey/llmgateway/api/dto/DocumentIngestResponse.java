package dev.akdubey.llmgateway.api.dto;

public record DocumentIngestResponse(String tenantId, String documentId, int chunks) {
}
