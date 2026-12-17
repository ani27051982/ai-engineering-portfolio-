package dev.akdubey.regrag.answer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.regrag.http.HttpTransport;
import java.net.URI;
import java.time.Duration;
import java.util.Map;

/**
 * OpenAI Chat Completions over plain HTTP ({@code POST {base}/chat/completions}, base defaults to
 * {@code https://api.openai.com/v1}), JSON mode, temperature 0. No vendor SDK.
 *
 * @author Animesh Kumar Dubey
 */
public final class OpenAiChat implements ChatModel {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpTransport transport;
    private final URI endpoint;
    private final String apiKey;
    private final String model;
    private final Duration timeout;

    public OpenAiChat(HttpTransport transport, String baseUrl, String apiKey, String model, Duration timeout) {
        this.transport = transport;
        this.endpoint = URI.create(baseUrl.replaceAll("/+$", "") + "/chat/completions");
        this.apiKey = apiKey;
        this.model = model;
        this.timeout = timeout;
    }

    @Override
    public String name() {
        return "openai:" + model;
    }

    @Override
    public String complete(String system, String user) {
        ObjectNode body = JSON.createObjectNode().put("model", model).put("temperature", 0);
        body.putObject("response_format").put("type", "json_object");
        var messages = body.putArray("messages");
        messages.addObject().put("role", "system").put("content", system);
        messages.addObject().put("role", "user").put("content", user);
        HttpTransport.Response response;
        try {
            response = transport.post(endpoint, Map.of("Authorization", "Bearer " + apiKey), body.toString(),
                    timeout);
        } catch (HttpTransport.TransportException e) {
            throw new LlmException("openai unreachable: " + e.getMessage());
        }
        if (!response.ok()) {
            throw new LlmException("openai returned HTTP " + response.status());
        }
        try {
            JsonNode content = JSON.readTree(response.body()).path("choices").path(0).path("message").path("content");
            if (!content.isTextual()) {
                throw new LlmException("openai response has no message content");
            }
            return content.asText();
        } catch (LlmException e) {
            throw e;
        } catch (Exception e) {
            throw new LlmException("openai response is not JSON");
        }
    }
}
