package dev.akdubey.llmgateway.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

/**
 * One conversation turn. Clients may send system, user and assistant roles;
 * the gateway itself adds "tool" turns while running tool calls.
 *
 * @author Animesh Kumar Dubey
 */
public record ChatMessage(
        @NotBlank @Pattern(regexp = "system|user|assistant", message = "must be system, user or assistant") String role,
        @NotBlank String content) {

    public static ChatMessage system(String content) {
        return new ChatMessage("system", content);
    }

    public static ChatMessage user(String content) {
        return new ChatMessage("user", content);
    }

    public static ChatMessage assistant(String content) {
        return new ChatMessage("assistant", content);
    }

    public static ChatMessage tool(String content) {
        return new ChatMessage("tool", content);
    }
}
