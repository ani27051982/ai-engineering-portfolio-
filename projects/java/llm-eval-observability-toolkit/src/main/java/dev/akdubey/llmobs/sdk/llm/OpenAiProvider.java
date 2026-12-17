package dev.akdubey.llmobs.sdk.llm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.sdk.HttpTransport;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;

/**
 * OpenAI Chat Completions over plain HTTP ({@code POST /v1/chat/completions}). Only constructed when
 * {@code OPENAI_API_KEY} is set; tested against a mocked {@link HttpTransport}.
 *
 * @author Animesh Kumar Dubey
 */
public final class OpenAiProvider implements LlmProvider {

    private final URI endpoint;
    private final String apiKey;
    private final HttpTransport transport;
    private final ObjectMapper json = new ObjectMapper();

    public OpenAiProvider(String baseUrl, String apiKey, HttpTransport transport) {
        this.endpoint = URI.create(baseUrl.replaceAll("/+$", "") + "/v1/chat/completions");
        this.apiKey = apiKey;
        this.transport = transport;
    }

    @Override
    public String system() {
        return "openai";
    }

    @Override
    public LlmResponse complete(LlmRequest request) {
        ObjectNode body = json.createObjectNode();
        body.put("model", request.model());
        body.put("max_tokens", request.maxTokens());
        body.put("temperature", request.temperature());
        ArrayNode messages = body.putArray("messages");
        if (request.system() != null && !request.system().isBlank()) {
            messages.addObject().put("role", "system").put("content", request.system());
        }
        messages.addObject().put("role", "user").put("content", request.userContent());
        HttpTransport.Response r;
        try {
            r = transport.post(endpoint, Map.of("Content-Type", "application/json",
                    "Authorization", "Bearer " + apiKey), json.writeValueAsString(body));
        } catch (IOException e) {
            throw new ProviderException("openai request failed: " + e.getMessage(), e);
        }
        if (r.status() < 200 || r.status() >= 300) {
            throw new ProviderException("openai returned HTTP " + r.status(), r.status());
        }
        try {
            JsonNode n = json.readTree(r.body());
            JsonNode choice = n.path("choices").path(0);
            String text = choice.path("message").path("content").asText("");
            return new LlmResponse(n.path("model").asText(request.model()), text,
                    n.path("usage").path("prompt_tokens").asInt(), n.path("usage").path("completion_tokens").asInt(),
                    List.of(choice.path("finish_reason").asText("stop")));
        } catch (IOException e) {
            throw new ProviderException("openai response is not JSON", e);
        }
    }
}
