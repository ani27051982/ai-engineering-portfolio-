package dev.akdubey.llmobs.sdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.SharedFiles;
import dev.akdubey.llmobs.ingest.SpanValidator;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tracer, spans, context propagation, redaction, deterministic ids and the wire format.
 *
 * @author Animesh Kumar Dubey
 */
class SdkTest {

    private final InMemorySpanExporter exporter = new InMemorySpanExporter();
    private final TimeSource.Simulated clock = new TimeSource.Simulated(Instant.parse("2026-12-01T00:00:00Z"));
    private final Tracer tracer = new Tracer(exporter, clock, IdGenerator.deterministic("t"), new Redactor(),
            Map.of(Attr.APP, "support-bot"));

    @Test
    void nestedSpansShareTheTraceAndPointToTheirParent() {
        tracer.inSpan("agent support-bot", "agent", agent -> {
            tracer.inSpan("tool lookup_order", "tool", tool -> {
                clock.advance(Duration.ofMillis(25));
                return null;
            });
            Span llm = tracer.startSpan("chat standin-pro", "llm");
            try (Span.Scope ignored = llm.makeCurrent()) {
                clock.advance(Duration.ofMillis(900));
            }
            llm.end();
            return null;
        });
        List<SpanData> spans = exporter.spans();
        assertThat(spans).hasSize(3);
        SpanData agent = spans.get(2);
        assertThat(agent.parentSpanId()).isNull();
        assertThat(spans).allMatch(s -> s.traceId().equals(agent.traceId()));
        assertThat(spans.get(0).parentSpanId()).isEqualTo(agent.spanId());
        assertThat(spans.get(1).parentSpanId()).isEqualTo(agent.spanId());
        assertThat(agent.durationMs()).isEqualTo(925.0);
        assertThat(spans).allMatch(s -> "support-bot".equals(s.attribute(Attr.APP)));
        assertThat(tracer.currentContext()).isNull();
    }

    @Test
    void exceptionsAreRecordedAndRethrown() {
        assertThatThrownBy(() -> tracer.inSpan("work", "chain", s -> {
            throw new IllegalStateException("boom for jane" + "@" + "example.org");
        })).isInstanceOf(IllegalStateException.class);
        SpanData s = exporter.spans().getFirst();
        assertThat(s.status()).isEqualTo("ERROR");
        assertThat(s.attribute(Attr.ERROR_TYPE)).isEqualTo("IllegalStateException");
        assertThat(s.statusMessage()).isEqualTo("boom for [REDACTED:EMAIL]");
    }

    @Test
    void promptAndCompletionAreRedactedBeforeExportAndCounted() {
        Span s = tracer.startSpan("chat", "llm");
        s.setPrompt("Card 4111 1111 1111 1111, mail ana" + "@" + "example.com, call (415) 555-0134. Order BF-20410001.");
        s.setCompletion("Call us at 415-555-0199.");
        s.addRetrievedContext(List.of("Contact desk" + "@" + "example.com"));
        s.setUser("customer-42");
        s.end();
        SpanData d = exporter.spans().getFirst();
        assertThat(d.prompt()).isEqualTo("Card [REDACTED:CARD], mail [REDACTED:EMAIL], call [REDACTED:PHONE]."
                + " Order BF-20410001.");
        assertThat(d.completion()).isEqualTo("Call us at [REDACTED:PHONE].");
        assertThat(d.retrievedContext()).containsExactly("Contact [REDACTED:EMAIL]");
        assertThat(d.attributes()).containsEntry(Attr.REDACTIONS_PROMPT, 3).containsEntry(Attr.REDACTIONS_COMPLETION, 1);
        assertThat(d.attribute(Attr.USER)).hasSize(16).isNotEqualTo("customer-42");
    }

    @Test
    void luhnDecidesWhatIsACardNumber() {
        assertThat(Redactor.isLuhnValid("4111 1111 1111 1111")).isTrue();
        assertThat(Redactor.isLuhnValid("4111 1111 1111 1112")).isFalse();
        assertThat(new Redactor().redact("ref 1234567812345678").text()).isEqualTo("ref 1234567812345678");
    }

    @Test
    void redactorPatternsAreTheSharedOnes() {
        JsonNode p = SharedFiles.yaml("config/evaluators.yaml").path("pii_patterns");
        assertThat(Redactor.CARD_REGEX).isEqualTo(p.path("card").asText());
        assertThat(Redactor.EMAIL_REGEX).isEqualTo(p.path("email").asText());
        assertThat(Redactor.PHONE_REGEX).isEqualTo(p.path("phone").asText());
    }

    @Test
    void unitAndDeterministicIdsMatchThePythonValues() {
        // Values computed with Python: int.from_bytes(sha256(k)[:8], "big") / 2**64 and hashlib hex digests.
        assertThat(Units.unit("demo|0|app")).isEqualTo(0.6925478178138167);
        assertThat(Units.unit("offline|x")).isEqualTo(0.3886651901174093);
        assertThat(Units.unit("4bf92f3577b34da6a3ce929d0e0e4736")).isEqualTo(0.2247740585351213);
        IdGenerator ids = IdGenerator.deterministic("demo-day");
        assertThat(ids.traceId()).isEqualTo("28d4579ca4464ca56a75b5e96d229ee6");
        assertThat(ids.spanId()).isEqualTo("338d2721a47a31a7");
    }

    @Test
    void randomIdsHaveTheW3cShape() {
        IdGenerator ids = IdGenerator.random();
        assertThat(ids.traceId()).matches("[0-9a-f]{32}");
        assertThat(ids.spanId()).matches("[0-9a-f]{16}");
    }

    @Test
    void wireBatchValidatesAgainstTheSharedSchemaAndRoundTrips() {
        Span s = tracer.startSpan("chat standin-pro", "llm");
        s.setAttribute(Attr.GEN_AI_SYSTEM, "standin").setAttribute(Attr.GEN_AI_OPERATION, "chat")
                .setAttribute(Attr.GEN_AI_REQUEST_MODEL, "standin-pro").setAttribute(Attr.GEN_AI_INPUT_TOKENS, 12)
                .setAttribute(Attr.GEN_AI_OUTPUT_TOKENS, 3).setAttribute(Attr.GEN_AI_FINISH_REASONS, List.of("stop"))
                .setAttribute(Attr.GEN_AI_REQUEST_TEMPERATURE, 0.2).setPrompt("hi").setCompletion("hello")
                .addRetrievedContext(List.of());
        s.end();
        ObjectMapper json = new ObjectMapper();
        JsonNode batch = SpanWire.batch(json, SpanWire.resource("svc"), exporter.spans());
        SpanValidator v = new SpanValidator();
        assertThat(v.validateEnvelope(batch)).isEmpty();
        assertThat(v.validateSpan(batch.path("spans").get(0))).isEmpty();
        SpanData back = SpanWire.fromJson(batch.path("spans").get(0));
        assertThat(back.completion()).isEqualTo("hello");
        assertThat(back.retrievedContext()).isEmpty();
        assertThat(back.attributes()).containsEntry(Attr.GEN_AI_INPUT_TOKENS, 12L)
                .containsEntry(Attr.GEN_AI_REQUEST_TEMPERATURE, 0.2);
        assertThat(batch.path("resource").path("sdk.name").asText()).isEqualTo("llmobs-java");
    }

    @Test
    void aCardNextToOtherDigitsIsFound() {
        String card = "4111 1111 1111 1111";
        assertThat(new Redactor().redact("card " + card + " 12/27").text()).isEqualTo("card [REDACTED:CARD] 12/27");
        assertThat(new Redactor().redact("order 1234567 " + card).text()).isEqualTo("order 1234567 [REDACTED:CARD]");
        assertThat(new Redactor().redact(card + ", " + card)).isEqualTo(
                new Redactor.Result("[REDACTED:CARD], [REDACTED:CARD]", 2));
        String many = "1 ".repeat(100_000);
        assertThat(new Redactor().redact(many)).isEqualTo(new Redactor.Result(many, 0));
    }

    @Test
    void plainTenDigitNumbersAreNotPhones() {
        for (String text : List.of("order 1764547200 shipped", "{\"invoice_number\": \"4100237781\"}")) {
            assertThat(new Redactor().redact(text)).isEqualTo(new Redactor.Result(text, 0));
        }
        for (String phone : List.of("415-555-0134", "(415) 555-0134", "415.555.0134", "+14155550134", "415 5550134")) {
            assertThat(new Redactor().redact("call " + phone + " now").text()).as(phone)
                    .isEqualTo("call [REDACTED:PHONE] now");
        }
    }

    private List<String> reasonsAgainst(SpanData d) {
        return new SpanValidator().validateSpan(SpanWire.toJson(new ObjectMapper(), d));
    }

    @Test
    void longTextsAreCutToWhatTheCollectorAccepts() {
        Span s = tracer.startSpan("n".repeat(300), "chain");
        s.setPrompt("p".repeat(200_001));
        s.setCompletion("\u0001".repeat(200_000));
        s.addRetrievedContext(Collections.nCopies(70, "d".repeat(9_000)));
        s.setAttribute("tool.arguments", "a".repeat(40_000));
        s.recordException(new IllegalStateException("upstream said " + "x".repeat(1_100)));
        s.end();
        SpanData d = exporter.spans().getFirst();
        assertThat(reasonsAgainst(d)).isEmpty();
        assertThat(d.name()).hasSize(256);
        assertThat(d.statusMessage()).hasSize(1024).startsWith("upstream said xxx");
        assertThat(d.retrievedContext()).hasSize(64);
        // An emoji is 4 bytes in UTF-8, not the 12 of its two escapes, so this completion fits as it is.
        s = tracer.startSpan("chat", "chain");
        s.setCompletion("\uD83D\uDE00".repeat(100_000));
        s.end();
        assertThat(exporter.spans().getLast().completion()).hasSize(200_000);
        assertThat(reasonsAgainst(exporter.spans().getLast())).isEmpty();
    }

    @Test
    void textThatNoStoreCanHoldIsReplaced() {
        Span s = tracer.startSpan("chat", "chain");
        s.setPrompt("a\0b \uD83D end");
        s.end();
        SpanData d = exporter.spans().getFirst();
        assertThat(d.prompt()).isEqualTo("a\uFFFDb \uFFFD end");
        assertThat(reasonsAgainst(d)).isEmpty();
    }

    @Test
    void everyTextOfASpanIsRedactedExceptIdsAndModelNames() {
        String mail = "jo.doe" + "@" + "example.org";
        Span s = tracer.startSpan("mail " + mail, "tool");
        s.setAttribute("tool.arguments", "{\"to\": \"" + mail + "\"}");
        s.setAttribute("tags", List.of("vip", mail));
        s.setAttribute("retries", 2);
        s.setAttribute(Attr.GEN_AI_REQUEST_MODEL, "claude-sonnet-5-5");
        s.setAttribute(Attr.USER, "customer-42");
        s.end();
        SpanData d = exporter.spans().getFirst();
        assertThat(d.name()).isEqualTo("mail [REDACTED:EMAIL]");
        assertThat(d.attributes()).containsEntry("tool.arguments", "{\"to\": \"[REDACTED:EMAIL]\"}")
                .containsEntry("tags", List.of("vip", "[REDACTED:EMAIL]")).containsEntry("retries", 2)
                .containsEntry(Attr.GEN_AI_REQUEST_MODEL, "claude-sonnet-5-5")
                .containsEntry(Attr.USER, UserIds.pseudonymise("customer-42"));
    }
}
