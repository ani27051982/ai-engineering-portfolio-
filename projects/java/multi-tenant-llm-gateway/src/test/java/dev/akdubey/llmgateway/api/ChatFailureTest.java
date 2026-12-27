package dev.akdubey.llmgateway.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.provider.LlmProvider;
import dev.akdubey.llmgateway.provider.ProviderException;
import dev.akdubey.llmgateway.provider.ProviderRequest;
import dev.akdubey.llmgateway.provider.ProviderResponse;
import dev.akdubey.llmgateway.rag.RagService;
import dev.akdubey.llmgateway.tenant.TokenBudget;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageEventSink;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Chat requests whose provider fails part way, behind a provider that plays a script: what is still
 * billed, and what must not be cached.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {
        "gateway.routing.models.scripted-only[0].provider=scripted",
        "gateway.routing.models.scripted-only[0].model=scripted-1",
        "gateway.routing.models.scripted-then-echo[0].provider=scripted",
        "gateway.routing.models.scripted-then-echo[0].model=scripted-1",
        "gateway.routing.models.scripted-then-echo[1].provider=echo",
        "gateway.routing.models.scripted-then-echo[1].model=echo-fast",
        "gateway.pricing.models.scripted-1.input-per-million=10",
        "gateway.pricing.models.scripted-1.output-per-million=100",
        "gateway.tenants[0].id=scripted-tenant",
        "gateway.tenants[0].api-key=scripted-key",
        "gateway.tenants[0].allowed-models=scripted-only,scripted-then-echo",
        "gateway.tenants[0].allowed-tools=calculator",
        "gateway.tenants[0].requests-per-minute=10000",
        "gateway.tenants[0].monthly-token-budget=1000000"})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class ChatFailureTest {

    static final Deque<Function<ProviderRequest, ProviderResponse>> SCRIPT = new ArrayDeque<>();
    static final List<UsageEvent> EVENTS = new CopyOnWriteArrayList<>();

    @TestConfiguration
    static class Scripted {
        @Bean
        LlmProvider scriptedProvider() {
            return new LlmProvider() {
                @Override
                public String name() {
                    return "scripted";
                }

                @Override
                public ProviderResponse complete(ProviderRequest request) {
                    return SCRIPT.remove().apply(request);
                }
            };
        }

        @Bean
        @Primary
        UsageEventSink capturingSink() {
            return EVENTS::add;
        }
    }

    @Autowired
    MockMvc mvc;
    @Autowired
    ObjectMapper json;
    @Autowired
    TokenBudget budget;
    @Autowired
    RagService rag;

    record Result(int status, JsonNode body, UsageEvent event) {
    }

    @BeforeEach
    void emptyScript() {
        SCRIPT.clear();
    }

    private Result chat(String model, String prompt, Map<String, Object> extra) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>(extra);
        body.put("model", model);
        body.put("messages", List.of(Map.of("role", "user", "content", prompt)));
        var response = mvc.perform(post("/v1/chat").header("X-Api-Key", "scripted-key")
                .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(body))).andReturn().getResponse();
        String id = response.getHeader("X-Request-Id");
        return new Result(response.getStatus(), json.readTree(response.getContentAsString()),
                EVENTS.stream().filter(e -> e.requestId().equals(id)).findFirst().orElseThrow());
    }

    private static ProviderResponse fail(ProviderRequest request) {
        throw new ProviderException("scripted outage");
    }

    @Test
    void tokensOfAToolRoundThatSucceededAreBilledWhenTheNextRoundFails() throws Exception {
        long before = budget.used("scripted-tenant");
        SCRIPT.add(r -> new ProviderResponse("/tool calculator 1+1", 100, 20));
        SCRIPT.add(ChatFailureTest::fail);

        Result result = chat("scripted-only", "add for me", Map.of("tools", List.of("calculator")));

        assertThat(result.status()).isEqualTo(502);
        assertThat(result.event().billable()).isTrue();
        assertThat(result.event().totalTokens()).isEqualTo(120);
        assertThat(result.event().costUsd()).isEqualByComparingTo("0.003");
        assertThat(result.event().providerModel()).isEqualTo("scripted-1");
        assertThat(budget.used("scripted-tenant") - before).isEqualTo(120);
    }

    @Test
    void failureThatCostNothingIsNotBilledAndGivesTheReservationBack() throws Exception {
        long before = budget.used("scripted-tenant");
        SCRIPT.add(ChatFailureTest::fail);

        Result result = chat("scripted-only", "nothing was served", Map.of());

        assertThat(result.status()).isEqualTo(502);
        assertThat(result.event().billable()).isFalse();
        assertThat(budget.used("scripted-tenant")).isEqualTo(before);
    }

    @Test
    void refusedAnswerIsBilledWithTheTokensTheVendorReports() throws Exception {
        SCRIPT.add(r -> {
            throw new ProviderException("scripted refused", 50, 5);
        });
        Result served = chat("scripted-then-echo", "refused, then echoed", Map.of());
        assertThat(served.status()).isEqualTo(200);
        long echoed = served.event().totalTokens() - 55;
        assertThat(echoed).isPositive();
        assertThat(served.body().at("/usage/totalTokens").asLong()).isEqualTo(served.event().totalTokens());
        assertThat(served.event().provider()).isEqualTo("echo");

        SCRIPT.add(r -> {
            throw new ProviderException("scripted refused", 50, 5);
        });
        Result failed = chat("scripted-only", "refused, nobody else", Map.of());
        assertThat(failed.status()).isEqualTo(502);
        assertThat(failed.event().totalTokens()).isEqualTo(55);
        assertThat(failed.event().provider()).isEqualTo("scripted");
    }

    @Test
    void fallbackAnswerIsNotCached() throws Exception {
        SCRIPT.add(ChatFailureTest::fail);
        SCRIPT.add(r -> new ProviderResponse("the real answer", 10, 3));

        assertThat(chat("scripted-then-echo", "short outage", Map.of()).body().get("provider").asText())
                .isEqualTo("echo");
        Result second = chat("scripted-then-echo", "short outage", Map.of());
        assertThat(second.body().get("cached").asBoolean()).isFalse();
        assertThat(second.body().get("content").asText()).isEqualTo("the real answer");
        // Answered by the first provider: this one is cached.
        assertThat(chat("scripted-then-echo", "short outage", Map.of()).body().get("cached").asBoolean()).isTrue();
    }

    @Test
    void emptyAnswerKeepsItsContentFieldAndIsNotCached() throws Exception {
        SCRIPT.add(r -> new ProviderResponse("", 10, 0));
        SCRIPT.add(r -> new ProviderResponse("now with text", 10, 3));

        Result empty = chat("scripted-only", "filtered", Map.of());
        assertThat(empty.body().has("content")).isTrue();
        assertThat(empty.body().get("content").asText()).isEmpty();
        assertThat(chat("scripted-only", "filtered", Map.of()).body().get("content").asText()).isEqualTo("now with text");
    }

    @Test
    void answerFromOldDocumentsIsNotCachedOverAnIngest() throws Exception {
        rag.ingest("scripted-tenant", "ports", "The billing service listens on port 7443.");
        // The new text arrives while the provider is still writing its answer from the old one.
        SCRIPT.add(r -> {
            rag.ingest("scripted-tenant", "ports", "The billing service listens on port 9000.");
            return new ProviderResponse("port 7443", 10, 3);
        });
        SCRIPT.add(r -> new ProviderResponse("port 9000", 10, 3));
        Map<String, Object> useRag = Map.of("useRag", true);

        chat("scripted-only", "Which port does the billing service listen on?", useRag);
        Result after = chat("scripted-only", "Which port does the billing service listen on?", useRag);

        assertThat(after.body().get("cached").asBoolean()).isFalse();
        assertThat(after.body().get("content").asText()).isEqualTo("port 9000");
    }
}
