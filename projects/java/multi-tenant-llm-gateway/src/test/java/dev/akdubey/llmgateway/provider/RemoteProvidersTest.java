package dev.akdubey.llmgateway.provider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.jsonPath;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withException;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withServerError;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.config.GatewayProperties.RemoteProvider;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

/**
 * The Anthropic and OpenAI adapters against a mocked HTTP server: the request body each vendor expects
 * (system prompt, tool protocol, tool results as user turns), the parsed reply and token usage, and the
 * failures that must surface as ProviderException so the router can fall back.
 *
 * @author Animesh Kumar Dubey
 */
class RemoteProvidersTest {

    private static final String BASE = "http://llm.test";

    private final List<ChatMessage> conversation = List.of(
            ChatMessage.system("Be brief."),
            ChatMessage.user("What time is it?"),
            ChatMessage.assistant("TOOL_CALL current_time"),
            ChatMessage.tool("12:00"));

    private static RemoteProvider config(String key) {
        return new RemoteProvider(BASE, key, null);
    }

    @Test
    void anthropicSendsSystemToolsAndTurnsAndParsesTextBlocks() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        AnthropicProvider provider = new AnthropicProvider(config("sk-ant"), builder);
        server.expect(requestTo(BASE + "/v1/messages"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("x-api-key", "sk-ant"))
                .andExpect(header("anthropic-version", AnthropicProvider.API_VERSION))
                .andExpect(jsonPath("$.model").value("claude-x"))
                .andExpect(jsonPath("$.max_tokens").value(1024))
                .andExpect(jsonPath("$.system").value(org.hamcrest.Matchers.startsWith("Be brief.\n\nYou can call one tool")))
                .andExpect(jsonPath("$.messages.length()").value(3))
                .andExpect(jsonPath("$.messages[2].role").value("user"))
                .andExpect(jsonPath("$.messages[2].content").value("Tool result: 12:00"))
                .andRespond(withSuccess("""
                        {"content":[{"type":"text","text":"It is "},{"type":"tool_use"},{"type":"text","text":"noon."}],
                         "stop_reason":"end_turn","usage":{"input_tokens":42,"output_tokens":3}}
                        """, MediaType.APPLICATION_JSON));

        ProviderResponse response = provider.complete(new ProviderRequest("claude-x", conversation, List.of("current_time")));

        assertThat(response).isEqualTo(new ProviderResponse("It is noon.", 42, 3));
        assertThat(provider.name()).isEqualTo("anthropic");
        assertThat(provider.isAvailable()).isTrue();
        server.verify();
    }

    @Test
    void anthropicWithoutSystemOrToolsOmitsTheSystemFieldAndEstimatesMissingUsage() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        AnthropicProvider provider = new AnthropicProvider(config("sk-ant"), builder);
        server.expect(requestTo(BASE + "/v1/messages"))
                .andExpect(jsonPath("$.system").doesNotExist())
                .andRespond(withSuccess("{\"content\":[{\"type\":\"text\",\"text\":\"hello there\"}]}", MediaType.APPLICATION_JSON));

        List<ChatMessage> messages = List.of(ChatMessage.user("hi"));
        ProviderResponse response = provider.complete(new ProviderRequest("claude-x", messages, List.of()));

        assertThat(response.content()).isEqualTo("hello there");
        assertThat(response.promptTokens()).isEqualTo(TokenEstimator.estimate(messages));
        assertThat(response.completionTokens()).isEqualTo(TokenEstimator.estimate("hello there"));
    }

    @Test
    void anthropicRefusalAndHttpErrorsBecomeProviderExceptions() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        AnthropicProvider provider = new AnthropicProvider(config("sk-ant"), builder);
        ProviderRequest request = new ProviderRequest("claude-x", List.of(ChatMessage.user("hi")), List.of());
        server.expect(requestTo(BASE + "/v1/messages"))
                .andRespond(withSuccess("{\"stop_reason\":\"refusal\",\"content\":[]}", MediaType.APPLICATION_JSON));
        server.expect(requestTo(BASE + "/v1/messages")).andRespond(withServerError());

        assertThatThrownBy(() -> provider.complete(request))
                .isInstanceOf(ProviderException.class).hasMessageContaining("stop_reason=refusal");
        assertThatThrownBy(() -> provider.complete(request))
                .isInstanceOf(ProviderException.class).hasMessageStartingWith("anthropic call failed")
                .hasCauseInstanceOf(org.springframework.web.client.RestClientException.class);
    }

    @Test
    void refusalCarriesTheTokensTheVendorReports() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        AnthropicProvider provider = new AnthropicProvider(config("sk-ant"), builder);
        server.expect(requestTo(BASE + "/v1/messages")).andRespond(withSuccess("""
                {"stop_reason":"refusal","content":[],"usage":{"input_tokens":42,"output_tokens":7}}
                """, MediaType.APPLICATION_JSON));

        assertThatThrownBy(() -> provider.complete(new ProviderRequest("m", List.of(ChatMessage.user("hi")), List.of())))
                .isInstanceOfSatisfying(ProviderException.class, e -> {
                    assertThat(e.promptTokens()).isEqualTo(42);
                    assertThat(e.completionTokens()).isEqualTo(7);
                });
    }

    /** The message reaches the tenant in the routing attempts; the vendor's body names the operator's account. */
    @Test
    void upstreamErrorTextStaysOutOfTheMessage() {
        ProviderRequest request = new ProviderRequest("m", List.of(ChatMessage.user("hi")), List.of());
        String body = "{\"error\":{\"message\":\"Incorrect API key provided: sk-abc***xyz, org-1234\"}}";

        RestClient.Builder openAi = RestClient.builder();
        MockRestServiceServer.bindTo(openAi).build().expect(requestTo(BASE + "/v1/chat/completions"))
                .andRespond(withStatus(HttpStatus.UNAUTHORIZED).body(body).contentType(MediaType.APPLICATION_JSON));
        assertThatThrownBy(() -> new OpenAiProvider(config("k"), openAi).complete(request))
                .isInstanceOf(ProviderException.class).hasMessage("openai call failed (HTTP 401)");

        RestClient.Builder anthropic = RestClient.builder();
        MockRestServiceServer.bindTo(anthropic).build().expect(requestTo(BASE + "/v1/messages"))
                .andRespond(withException(new java.io.IOException("connect to 10.1.2.3 refused")));
        assertThatThrownBy(() -> new AnthropicProvider(config("k"), anthropic).complete(request))
                .isInstanceOf(ProviderException.class).hasMessage("anthropic call failed (ResourceAccessException)");
    }

    @Test
    void anthropicEmptyBodyIsAnError() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        AnthropicProvider provider = new AnthropicProvider(config("sk-ant"), builder);
        server.expect(requestTo(BASE + "/v1/messages")).andRespond(withSuccess());

        assertThatThrownBy(() -> provider.complete(new ProviderRequest("m", List.of(ChatMessage.user("hi")), List.of())))
                .isInstanceOf(ProviderException.class).hasMessage("anthropic returned an empty body");
    }

    @Test
    void openAiPutsTheSystemPromptFirstAndParsesTheFirstChoice() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        OpenAiProvider provider = new OpenAiProvider(new RemoteProvider(BASE, "sk-oai", 64), builder);
        server.expect(requestTo(BASE + "/v1/chat/completions"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("Authorization", "Bearer sk-oai"))
                .andExpect(jsonPath("$.max_completion_tokens").value(64))
                .andExpect(jsonPath("$.messages.length()").value(4))
                .andExpect(jsonPath("$.messages[0].role").value("system"))
                .andExpect(jsonPath("$.messages[0].content").value(org.hamcrest.Matchers.containsString("calculator")))
                .andExpect(jsonPath("$.messages[3].role").value("user"))
                .andExpect(jsonPath("$.messages[3].content").value("Tool result: 12:00"))
                .andRespond(withSuccess("""
                        {"choices":[{"message":{"role":"assistant","content":"Noon."}}],
                         "usage":{"prompt_tokens":30,"completion_tokens":2}}
                        """, MediaType.APPLICATION_JSON));

        ProviderResponse response = provider.complete(new ProviderRequest("gpt-x", conversation, List.of("current_time", "calculator")));

        assertThat(response).isEqualTo(new ProviderResponse("Noon.", 30, 2));
        assertThat(provider.name()).isEqualTo("openai");
        assertThat(provider.isAvailable()).isTrue();
        server.verify();
    }

    @Test
    void openAiWithoutSystemSendsOnlyTheTurnsAndEstimatesMissingUsage() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        OpenAiProvider provider = new OpenAiProvider(config("sk-oai"), builder);
        server.expect(requestTo(BASE + "/v1/chat/completions"))
                .andExpect(jsonPath("$.messages.length()").value(1))
                .andExpect(jsonPath("$.messages[0].role").value("user"))
                .andRespond(withSuccess("{\"choices\":[]}", MediaType.APPLICATION_JSON));

        List<ChatMessage> messages = List.of(ChatMessage.user("hi"));
        ProviderResponse response = provider.complete(new ProviderRequest("gpt-x", messages, List.of()));

        assertThat(response.content()).isEmpty();
        assertThat(response.promptTokens()).isEqualTo(TokenEstimator.estimate(messages));
    }

    @Test
    void openAiErrorsAndEmptyBodiesBecomeProviderExceptions() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        OpenAiProvider provider = new OpenAiProvider(config("sk-oai"), builder);
        ProviderRequest request = new ProviderRequest("gpt-x", List.of(ChatMessage.user("hi")), List.of());
        server.expect(requestTo(BASE + "/v1/chat/completions")).andRespond(withSuccess());
        server.expect(requestTo(BASE + "/v1/chat/completions")).andRespond(withServerError());

        assertThatThrownBy(() -> provider.complete(request))
                .isInstanceOf(ProviderException.class).hasMessage("openai returned an empty body");
        assertThatThrownBy(() -> provider.complete(request))
                .isInstanceOf(ProviderException.class).hasMessageStartingWith("openai call failed");
    }

    @Test
    void providersWithoutAKeyAreUnavailable() {
        assertThat(new AnthropicProvider(config(" "), RestClient.builder()).isAvailable()).isFalse();
        assertThat(new OpenAiProvider(config(null), RestClient.builder()).isAvailable()).isFalse();
    }

    @Test
    void promptRenderingDescribesToolsAndMapsToolTurns() {
        assertThat(PromptRendering.toolInstructions(List.of())).isNull();
        assertThat(PromptRendering.toolInstructions(List.of("calculator")))
                .contains("Available tools: calculator").contains(dev.akdubey.llmgateway.tools.ToolCallParser.PREFIX);
        assertThat(PromptRendering.joinedSystem(List.of(ChatMessage.user("hi")), List.of())).isEmpty();
        assertThat(PromptRendering.joinedSystem(List.of(ChatMessage.system("a"), ChatMessage.system("b")), List.of()))
                .isEqualTo("a\n\nb");
        assertThat(PromptRendering.joinedSystem(List.of(), List.of("calculator"))).startsWith("You can call one tool");
        assertThat(PromptRendering.roleFor(ChatMessage.tool("x"))).isEqualTo("user");
        assertThat(PromptRendering.roleFor(ChatMessage.assistant("x"))).isEqualTo("assistant");
        assertThat(PromptRendering.contentFor(ChatMessage.user("x"))).isEqualTo("x");
    }
}
