package dev.akdubey.llmobs.sdk.llm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.sdk.HttpTransport;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;

/**
 * Anthropic Messages API over plain HTTP ({@code POST /v1/messages}). Only constructed when
 * {@code ANTHROPIC_API_KEY} is set; tested against a mocked {@link HttpTransport}. The models think before they
 * answer and that counts toward max_tokens, so a small limit can end a reply before its first text block.
 *
 * @author Animesh Kumar Dubey
 */
public final class AnthropicProvider implements LlmProvider {

    static final String VERSION = "2023-06-01";

    private final URI endpoint;
    private final String apiKey;
    private final HttpTransport transport;
    private final ObjectMapper json = new ObjectMapper();

    public AnthropicProvider(String baseUrl, String apiKey, HttpTransport transport) {
        this.endpoint = URI.create(baseUrl.replaceAll("/+$", "") + "/v1/messages");
        this.apiKey = apiKey;
        this.transport = transport;
    }

    @Override
    public String system() {
        return "anthropic";
    }

    /** Current models answer 400 to temperature, top_p and top_k. */
    @Override
    public boolean sendsTemperature() {
        return false;
    }

    @Override
    public LlmResponse complete(LlmRequest request) {
        ObjectNode body = json.createObjectNode();
        body.put("model", request.model());
        body.put("max_tokens", request.maxTokens());
        if (request.system() != null && !request.system().isBlank()) {
            body.put("system", request.system());
        }
        body.putArray("messages").addObject().put("role", "user").put("content", request.userContent());
        HttpTransport.Response r;
        try {
            r = transport.post(endpoint, Map.of("Content-Type", "application/json", "x-api-key", apiKey,
                    "anthropic-version", VERSION), json.writeValueAsString(body));
        } catch (IOException e) {
            throw new ProviderException("anthropic request failed: " + e.getMessage(), e);
        }
        if (r.status() < 200 || r.status() >= 300) {
            throw new ProviderException("anthropic returned HTTP " + r.status(), r.status());
        }
        try {
            JsonNode n = json.readTree(r.body());
            StringBuilder text = new StringBuilder();
            n.path("content").forEach(block -> {
                if ("text".equals(block.path("type").asText())) {
                    text.append(block.path("text").asText());
                }
            });
            return new LlmResponse(n.path("model").asText(request.model()), text.toString(),
                    n.path("usage").path("input_tokens").asInt(), n.path("usage").path("output_tokens").asInt(),
                    List.of(n.path("stop_reason").asText("end_turn")));
        } catch (IOException e) {
            throw new ProviderException("anthropic response is not JSON", e);
        }
    }
}
