package dev.akdubey.llmgateway.provider;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmgateway.config.GatewayProperties.RemoteProvider;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/** Minimal OpenAI Chat Completions adapter. Only active when OPENAI_API_KEY is set.
 *
 * @author Animesh Kumar Dubey
 */
public class OpenAiProvider implements LlmProvider {

    private final RemoteProvider config;
    private final RestClient restClient;

    public OpenAiProvider(RemoteProvider config, RestClient.Builder builder) {
        this.config = config;
        this.restClient = builder.baseUrl(config.baseUrl()).build();
    }

    @Override
    public String name() {
        return "openai";
    }

    @Override
    public boolean isAvailable() {
        return config.hasApiKey();
    }

    @Override
    public ProviderResponse complete(ProviderRequest request) {
        List<Map<String, String>> messages = new ArrayList<>();
        String system = PromptRendering.joinedSystem(request.messages(), request.tools());
        if (!system.isEmpty()) {
            messages.add(Map.of("role", "system", "content", system));
        }
        request.messages().stream()
                .filter(m -> !"system".equals(m.role()))
                .forEach(m -> messages.add(Map.of("role", PromptRendering.roleFor(m), "content", PromptRendering.contentFor(m))));

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", request.model());
        body.put("messages", messages);
        body.put("max_completion_tokens", config.maxTokens());
        try {
            JsonNode json = restClient.post()
                    .uri("/v1/chat/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("Authorization", "Bearer " + config.apiKey())
                    .body(body)
                    .retrieve()
                    .body(JsonNode.class);
            if (json == null) {
                throw new ProviderException("openai returned an empty body");
            }
            String content = json.path("choices").path(0).path("message").path("content").asText("");
            JsonNode usage = json.path("usage");
            return new ProviderResponse(content,
                    usage.path("prompt_tokens").asLong(TokenEstimator.estimate(request.messages())),
                    usage.path("completion_tokens").asLong(TokenEstimator.estimate(content)));
        } catch (RestClientException e) {
            throw new ProviderException("openai call failed: " + e.getMessage(), e);
        }
    }
}
