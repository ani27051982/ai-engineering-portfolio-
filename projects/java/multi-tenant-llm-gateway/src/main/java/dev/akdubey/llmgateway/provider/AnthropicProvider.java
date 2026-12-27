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

/** Minimal Anthropic Messages API adapter. Only active when ANTHROPIC_API_KEY is set.
 *
 * @author Animesh Kumar Dubey
 */
public class AnthropicProvider implements LlmProvider {

    static final String API_VERSION = "2023-06-01";

    private final RemoteProvider config;
    private final RestClient restClient;

    public AnthropicProvider(RemoteProvider config, RestClient.Builder builder) {
        this.config = config;
        this.restClient = builder.baseUrl(config.baseUrl()).build();
    }

    @Override
    public String name() {
        return "anthropic";
    }

    @Override
    public boolean isAvailable() {
        return config.hasApiKey();
    }

    @Override
    public ProviderResponse complete(ProviderRequest request) {
        List<Map<String, String>> messages = new ArrayList<>();
        request.messages().stream()
                .filter(m -> !"system".equals(m.role()))
                .forEach(m -> messages.add(Map.of("role", PromptRendering.roleFor(m), "content", PromptRendering.contentFor(m))));

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", request.model());
        body.put("max_tokens", config.maxTokens());
        String system = PromptRendering.joinedSystem(request.messages(), request.tools());
        if (!system.isEmpty()) {
            body.put("system", system);
        }
        body.put("messages", messages);
        try {
            JsonNode json = restClient.post()
                    .uri("/v1/messages")
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("x-api-key", config.apiKey())
                    .header("anthropic-version", API_VERSION)
                    .body(body)
                    .retrieve()
                    .body(JsonNode.class);
            if (json == null) {
                throw new ProviderException("anthropic returned an empty body");
            }
            if ("refusal".equals(json.path("stop_reason").asText())) {
                throw new ProviderException("anthropic declined the request (stop_reason=refusal)",
                        json.path("usage").path("input_tokens").asLong(0),
                        json.path("usage").path("output_tokens").asLong(0));
            }
            StringBuilder text = new StringBuilder();
            for (JsonNode block : json.path("content")) {
                if ("text".equals(block.path("type").asText())) {
                    text.append(block.path("text").asText());
                }
            }
            String content = text.toString();
            JsonNode usage = json.path("usage");
            return new ProviderResponse(content,
                    usage.path("input_tokens").asLong(TokenEstimator.estimate(request.messages())),
                    usage.path("output_tokens").asLong(TokenEstimator.estimate(content)));
        } catch (RestClientException e) {
            throw ProviderException.callFailed(name(), e);
        }
    }
}
