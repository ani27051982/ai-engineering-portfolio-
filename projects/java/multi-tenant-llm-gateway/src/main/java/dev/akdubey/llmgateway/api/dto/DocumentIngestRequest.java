package dev.akdubey.llmgateway.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * @param documentId caller-chosen identifier; re-ingesting the same id replaces it
 * @param text       raw text, split into chunks by the gateway
 *
 * @author Animesh Kumar Dubey
 */
public record DocumentIngestRequest(
        @NotBlank @Size(max = 200) String documentId,
        @NotBlank @Size(max = 200_000) String text) {
}
