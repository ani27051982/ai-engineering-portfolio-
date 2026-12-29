package dev.akdubey.regrag.answer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.regrag.http.HttpTransport;
import java.net.URI;
import java.time.Duration;
import java.util.Map;

/**
 * Anthropic Messages API over plain HTTP ({@code POST {base}/v1/messages}, {@code anthropic-version: 2023-06-01}),
 * without a temperature, which the current models refuse. The reply is the concatenation of the text blocks (thinking
 * blocks may come before them). A reply that was refused or cut off is a failure. No vendor SDK.
 *
 * @author Animesh Kumar Dubey
 */
public final class AnthropicChat implements ChatModel {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpTransport transport;
    private final URI endpoint;
    private final String apiKey;
    private final String model;
    private final int maxTokens;
    private final Duration timeout;

    public AnthropicChat(HttpTransport transport, String baseUrl, String apiKey, String model, int maxTokens,
            Duration timeout) {
        this.transport = transport;
        this.endpoint = URI.create(baseUrl.replaceAll("/+$", "") + "/v1/messages");
        this.apiKey = apiKey;
        this.model = model;
        this.maxTokens = maxTokens;
        this.timeout = timeout;
    }

    @Override
    public String name() {
        return "anthropic:" + model;
    }

    @Override
    public String complete(String system, String user) {
        ObjectNode body = JSON.createObjectNode().put("model", model).put("max_tokens", maxTokens)
                .put("system", system);
        body.putArray("messages").addObject().put("role", "user").put("content", user);
        HttpTransport.Response response;
        try {
            response = transport.post(endpoint, Map.of("x-api-key", apiKey, "anthropic-version", "2023-06-01"),
                    body.toString(), timeout);
        } catch (HttpTransport.TransportException e) {
            throw new LlmException("anthropic unreachable: " + e.getMessage());
        }
        if (!response.ok()) {
            throw new LlmException("anthropic returned HTTP " + response.status());
        }
        try {
            JsonNode reply = JSON.readTree(response.body());
            String stopReason = reply.path("stop_reason").asText("");
            if (stopReason.equals("refusal") || stopReason.equals("max_tokens")) {
                throw new LlmException("anthropic stopped without a usable answer: " + stopReason);
            }
            StringBuilder text = new StringBuilder();
            for (JsonNode block : reply.path("content")) {
                if ("text".equals(block.path("type").asText())) {
                    text.append(block.path("text").asText());
                }
            }
            if (text.toString().isBlank()) {
                throw new LlmException("anthropic response has no text");
            }
            return text.toString();
        } catch (LlmException e) {
            throw e;
        } catch (Exception e) {
            throw new LlmException("anthropic response is not JSON");
        }
    }
}
