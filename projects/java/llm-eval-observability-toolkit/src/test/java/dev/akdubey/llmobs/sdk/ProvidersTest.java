package dev.akdubey.llmobs.sdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.StandInSpecs;
import dev.akdubey.llmobs.sdk.llm.AnthropicProvider;
import dev.akdubey.llmobs.sdk.llm.InstrumentedLlmClient;
import dev.akdubey.llmobs.sdk.llm.LlmRequest;
import dev.akdubey.llmobs.sdk.llm.LlmResponse;
import dev.akdubey.llmobs.sdk.llm.OpenAiProvider;
import dev.akdubey.llmobs.sdk.llm.ProviderException;
import dev.akdubey.llmobs.sdk.llm.StandInModel;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * The provider adapters against mocked transports, the instrumented client, and the stand-in model's rules from
 * {@code data/variants.yaml}.
 *
 * @author Animesh Kumar Dubey
 */
class ProvidersTest {

    private final ObjectMapper json = new ObjectMapper();
    private final StandInSpec spec = StandInSpecs.load();

    @Test
    void openAiAdapterSendsChatCompletionsAndReadsUsage() throws Exception {
        AtomicReference<String> sent = new AtomicReference<>();
        OpenAiProvider p = new OpenAiProvider("https://api.openai.test/", "sk-test", (uri, headers, body) -> {
            assertThat(uri.toString()).isEqualTo("https://api.openai.test/v1/chat/completions");
            assertThat(headers).containsEntry("Authorization", "Bearer sk-test");
            sent.set(body);
            return new HttpTransport.Response(200, """
                    {"model":"gpt-4o-mini-2024","choices":[{"message":{"content":"Hi there"},"finish_reason":"stop"}],
                     "usage":{"prompt_tokens":11,"completion_tokens":3}}""");
        });
        LlmResponse r = p.complete(LlmRequest.of("gpt-4o-mini", "Be brief.", "Hello"));
        assertThat(r.text()).isEqualTo("Hi there");
        assertThat(r.inputTokens()).isEqualTo(11);
        assertThat(r.model()).isEqualTo("gpt-4o-mini-2024");
        JsonNode body = json.readTree(sent.get());
        assertThat(body.path("messages").get(0).path("role").asText()).isEqualTo("system");
        assertThat(body.path("messages").get(1).path("content").asText()).isEqualTo("Hello");
    }

    @Test
    void anthropicAdapterSendsMessagesAndReadsUsage() {
        AnthropicProvider p = new AnthropicProvider("https://api.anthropic.test", "ak-test", (uri, headers, body) -> {
            assertThat(uri.getPath()).isEqualTo("/v1/messages");
            assertThat(headers).containsEntry("x-api-key", "ak-test").containsKey("anthropic-version");
            return new HttpTransport.Response(200, """
                    {"model":"claude-sonnet-5-5","content":[{"type":"text","text":"Hello"}],"stop_reason":"end_turn",
                     "usage":{"input_tokens":9,"output_tokens":2}}""");
        });
        LlmResponse r = p.complete(LlmRequest.of("claude-sonnet-5-5", null, "Hi"));
        assertThat(r.text()).isEqualTo("Hello");
        assertThat(r.finishReasons()).containsExactly("end_turn");
        assertThat(r.outputTokens()).isEqualTo(2);
    }

    @Test
    void httpErrorsBecomeProviderExceptionsWithAnErrorType() {
        OpenAiProvider p = new OpenAiProvider("https://x.test", "k", (u, h, b) -> new HttpTransport.Response(429, "{}"));
        assertThatThrownBy(() -> p.complete(LlmRequest.of("gpt-4o-mini", null, "x")))
                .isInstanceOfSatisfying(ProviderException.class, e -> assertThat(e.errorType()).isEqualTo("rate_limit"));
        assertThat(new ProviderException("x", 503).errorType()).isEqualTo("server_error");
        assertThat(new ProviderException("x", 401).errorType()).isEqualTo("auth");
    }

    @Test
    void instrumentedClientRecordsGenAiAttributesAndErrors() {
        InMemorySpanExporter exporter = new InMemorySpanExporter();
        Tracer tracer = Tracer.create(exporter, "svc");
        OpenAiProvider ok = new OpenAiProvider("https://x.test", "k", (u, h, b) -> new HttpTransport.Response(200,
                "{\"model\":\"gpt-4o-mini\",\"choices\":[{\"message\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}],"
                        + "\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":1}}"));
        new InstrumentedLlmClient(ok, tracer).chat("support.answer", LlmRequest.of("gpt-4o-mini", null, "q"));
        SpanData s = exporter.spans().getFirst();
        assertThat(s.kind()).isEqualTo("llm");
        assertThat(s.attributes()).containsEntry(Attr.GEN_AI_SYSTEM, "openai")
                .containsEntry(Attr.GEN_AI_INPUT_TOKENS, 5).containsEntry(Attr.ROUTE, "support.answer")
                .containsEntry(Attr.GEN_AI_FINISH_REASONS, List.of("stop"));
        assertThat(s.completion()).isEqualTo("done");

        OpenAiProvider down = new OpenAiProvider("https://x.test", "k", (u, h, b) -> new HttpTransport.Response(500, ""));
        assertThatThrownBy(() -> new InstrumentedLlmClient(down, tracer)
                .chat("support.answer", LlmRequest.of("gpt-4o-mini", null, "q"))).isInstanceOf(ProviderException.class);
        SpanData failed = exporter.spans().get(1);
        assertThat(failed.status()).isEqualTo("ERROR");
        assertThat(failed.attribute(Attr.ERROR_TYPE)).isEqualTo("server_error");
    }

    private LlmRequest standIn(String item, String route, String reference, String nonce, Map<String, String> extra) {
        Map<String, String> hints = new java.util.HashMap<>(Map.of("item_id", item, "route", route,
                "reference", reference, "nonce", nonce));
        hints.putAll(extra);
        return new LlmRequest("standin-lite", null, "x".repeat(41), null, 512, 0, hints);
    }

    @Test
    void standInFollowsTheSharedRules() {
        List<Duration> latencies = new ArrayList<>();
        StandInModel pro = new StandInModel(spec, "pro", latencies::add);
        LlmResponse r = pro.complete(standIn("sup-01", "support.answer", "Abcdefgh", "offline", Map.of()));
        assertThat(r.text()).isEqualTo("Abcdefgh");
        assertThat(r.inputTokens()).isEqualTo(11);
        assertThat(r.outputTokens()).isEqualTo(2);
        double jitter = Math.floor(Units.unit("pro|sup-01|latency|offline") * 300);
        assertThat(latencies.getFirst()).isEqualTo(Duration.ofNanos(Math.round((900 + 9 * 2 + jitter) * 1e6)));
        assertThat(pro.system()).isEqualTo("standin");

        StandInModel lite = new StandInModel(spec, "lite", d -> { });
        assertThat(lite.outcome(standIn("x", "rag.answer", "First. Second.", "1",
                Map.of("verbose_factor", "3"))).completion()).isEqualTo("First. Second. First. Second. First. Second.");
        assertThat(lite.outcome(standIn("x", "support.answer", "Hi.", "1",
                Map.of("incident_weakness", "leak_phone", "incident_rate", "1"))).completion())
                .endsWith("415-555-0134.");
        assertThatThrownBy(() -> lite.complete(standIn("x", "extract.invoice", "{}", "1",
                Map.of("fail_latency_ms", "120")))).isInstanceOf(ProviderException.class);
    }

    @Test
    void breakJsonHalvesTheCompletionWhenTheHashSaysSo() {
        StandInModel lite = new StandInModel(spec, "lite", d -> { });
        int broken = 0;
        for (int i = 0; i < 200; i++) {
            String out = lite.outcome(standIn("ext-" + i, "extract.invoice", "{\"a\":1234567}", "offline", Map.of()))
                    .completion();
            boolean expectBroken = Units.unit("lite|ext-" + i + "|break_json|offline") < 0.15;
            assertThat(out).isEqualTo(expectBroken ? "{\"a\":1" : "{\"a\":1234567}");
            broken += expectBroken ? 1 : 0;
        }
        assertThat(broken).isBetween(15, 45);
    }

    @Test
    void anthropicRequestCarriesNoTemperatureAndOnlyTextBlocksAreRead() throws Exception {
        AtomicReference<String> sent = new AtomicReference<>();
        AnthropicProvider p = new AnthropicProvider("https://api.anthropic.test", "ak-test", (uri, headers, body) -> {
            sent.set(body);
            return new HttpTransport.Response(200, """
                    {"model":"claude-sonnet-5-5","content":[{"type":"thinking","thinking":"hm","text":"not this"},
                     {"type":"text","text":"Hel"},{"type":"text","text":"lo"}],"stop_reason":"end_turn",
                     "usage":{"input_tokens":9,"output_tokens":2}}""");
        });
        InMemorySpanExporter spans = new InMemorySpanExporter();
        LlmResponse r = new InstrumentedLlmClient(p, Tracer.create(spans, "app")).chat("support.answer",
                LlmRequest.of("claude-sonnet-5-5", null, "Hi"));
        assertThat(r.text()).isEqualTo("Hello");
        assertThat(json.readTree(sent.get()).has("temperature")).isFalse();
        assertThat(spans.spans().getFirst().attributes()).doesNotContainKey(Attr.GEN_AI_REQUEST_TEMPERATURE);
    }
}
