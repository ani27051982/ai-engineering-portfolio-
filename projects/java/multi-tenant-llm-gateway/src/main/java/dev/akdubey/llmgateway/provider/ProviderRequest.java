package dev.akdubey.llmgateway.provider;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import java.util.List;

/**
 * @param model    the provider-specific model id resolved by the router
 * @param messages full prompt including any RAG context and tool turns
 * @param tools    tool names offered for this call (empty means none)
 *
 * @author Animesh Kumar Dubey
 */
public record ProviderRequest(String model, List<ChatMessage> messages, List<String> tools) {

    public ProviderRequest withModel(String providerModel) {
        return new ProviderRequest(providerModel, messages, tools);
    }
}
