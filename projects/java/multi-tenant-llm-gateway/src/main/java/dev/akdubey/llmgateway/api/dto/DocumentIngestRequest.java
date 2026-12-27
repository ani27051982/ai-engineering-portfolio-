package dev.akdubey.llmgateway.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * @param documentId caller-chosen identifier; re-ingesting the same id replaces it
 * @param text       raw text, split into chunks by the gateway
 *
 * @author Animesh Kumar Dubey
 */
public record DocumentIngestRequest(
        @NotBlank @Size(max = 200) @Pattern(regexp = NO_NUL, message = NUL_MESSAGE) String documentId,
        @NotBlank @Size(max = 200_000) @Pattern(regexp = NO_NUL, message = NUL_MESSAGE) String text) {

    /** Postgres cannot store the NUL character in text, so it is refused with every store. */
    private static final String NO_NUL = "[^\\x00]*+";
    private static final String NUL_MESSAGE = "must not contain the NUL character";
}
