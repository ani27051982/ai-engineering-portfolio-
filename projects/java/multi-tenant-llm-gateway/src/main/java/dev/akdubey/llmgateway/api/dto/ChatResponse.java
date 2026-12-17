package dev.akdubey.llmgateway.api.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * Response body for a chat completion: content, provider, tool calls, RAG
 * sources and token usage.
 *
 * @author Animesh Kumar Dubey
 */
@JsonInclude(JsonInclude.Include.NON_EMPTY)
public record ChatResponse(
        String id,
        String model,
        String provider,
        String providerModel,
        String content,
        boolean cached,
        List<ToolCallResult> toolCalls,
        List<RagSource> ragSources,
        List<RouteAttempt> attempts,
        Usage usage) {

    public ChatResponse asCacheHit(String newId) {
        return new ChatResponse(newId, model, provider, providerModel, content, true,
                toolCalls, ragSources, List.of(), new Usage(0, 0, 0));
    }

    public record Usage(long promptTokens, long completionTokens, long totalTokens) {
    }

    public record ToolCallResult(String name, String arguments, String result) {
    }

    public record RagSource(String documentId, int chunkIndex, double score) {
    }

    /** One provider attempt made by the router, in order. */
    public record RouteAttempt(String provider, String outcome, long latencyMs, String error) {
    }
}
