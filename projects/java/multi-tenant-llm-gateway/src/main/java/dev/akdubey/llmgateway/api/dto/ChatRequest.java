package dev.akdubey.llmgateway.api.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.util.List;

/**
 * @param model    logical model name, e.g. "fast" or "smart"
 * @param messages conversation so far
 * @param useRag   retrieve context from the caller's own document store
 * @param tools    names of tools the model may call for this request
 *
 * @author Animesh Kumar Dubey
 */
public record ChatRequest(
        @NotBlank String model,
        @NotEmpty List<@NotNull @Valid ChatMessage> messages,
        Boolean useRag,
        List<String> tools) {

    public ChatRequest {
        useRag = useRag != null && useRag;
        tools = tools != null ? List.copyOf(tools) : List.of();
    }
}
