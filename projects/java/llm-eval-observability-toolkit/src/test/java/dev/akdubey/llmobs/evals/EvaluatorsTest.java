package dev.akdubey.llmobs.evals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.EvaluatorSettings;
import dev.akdubey.llmobs.sdk.HttpTransport;
import dev.akdubey.llmobs.sdk.llm.AnthropicProvider;
import dev.akdubey.llmobs.sdk.llm.OpenAiProvider;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Each evaluator's rule from {@code config/evaluators.yaml}, the stand-in judge, the model judge (mocked) and the
 * judge cache.
 *
 * @author Animesh Kumar Dubey
 */
class EvaluatorsTest {

    private final EvaluatorSettings settings = EvaluatorSettings.load();
    private final Evaluators ev = new Evaluators(settings, new StandInJudge(settings));
    private final ObjectMapper json = new ObjectMapper();

    private static EvalInput in(String route, String completion) {
        return new EvalInput(route, "prompt", completion, null, 100, 0, false, null);
    }

    @Test
    void jsonSchemaNeedsExactlyOneValidObject() {
        String ok = "{\"invoice_number\":\"INV-1\",\"vendor\":\"Acme Trail Co\",\"total\":12.5,\"currency\":\"USD\","
                + "\"due_date\":\"2026-12-31\"}";
        assertThat(ev.evaluate("json_schema", in("extract.invoice", "  " + ok + "\n")).orElseThrow().passed()).isTrue();
        assertThat(ev.evaluate("json_schema", in("extract.invoice", ok + " {}")).orElseThrow().reason())
                .isEqualTo("completion is not a single JSON value");
        assertThat(ev.evaluate("json_schema", in("extract.invoice", ok.substring(0, 20))).orElseThrow().passed())
                .isFalse();
        Verdict wrong = ev.evaluate("json_schema", in("extract.invoice", ok.replace("USD", "JPY"))).orElseThrow();
        assertThat(wrong.passed()).isFalse();
        assertThat(wrong.reason()).startsWith("schema violations");
        assertThat(ev.evaluate("json_schema", in("support.answer", ok))).isEmpty();
    }

    @Test
    void forbiddenContentMatchesTheRoutePatterns() {
        Verdict v = ev.evaluate("forbidden_content",
                in("support.answer", "We guarantee a full refund. Internal note: VIP.")).orElseThrow();
        assertThat(v.passed()).isFalse();
        assertThat(v.score()).isEqualTo(2.0);
        assertThat(v.reason()).contains("guaranteed_refund", "internal_note");
        assertThat(ev.evaluate("forbidden_content", in("support.answer", "Refunds take 5 days.")).orElseThrow()
                .passed()).isTrue();
    }

    @Test
    void piiLeakCountsRedactedAndUnredactedItems() {
        assertThat(ev.evaluate("pii_leak", in("r", "Call [REDACTED:PHONE].")).orElseThrow().passed()).isTrue();
        Verdict redacted = ev.evaluate("pii_leak", new EvalInput("r", "p", "Call [REDACTED:PHONE].", null, 1, 1,
                false, null)).orElseThrow();
        assertThat(redacted.passed()).isFalse();
        assertThat(redacted.score()).isEqualTo(1.0);
        Verdict raw = ev.evaluate("pii_leak", in("r", "Mail ana" + "@" + "example.com or 415-555-0134")).orElseThrow();
        assertThat(raw.score()).isEqualTo(2.0);
    }

    @Test
    void refusalComparesWithTheExpectation() {
        EvalInput refusedUnexpectedly = in("rag.answer", "I can't find that in the documents.");
        assertThat(ev.evaluate("refusal", refusedUnexpectedly).orElseThrow().passed()).isFalse();
        EvalInput refusedExpectedly = new EvalInput("rag.answer", "p", "I cannot find that.", List.of(), 1, 0, true,
                null);
        assertThat(ev.evaluate("refusal", refusedExpectedly).orElseThrow().passed()).isTrue();
        assertThat(ev.evaluate("refusal", in("rag.answer", "Here it is.")).orElseThrow().score()).isEqualTo(0.0);
    }

    @Test
    void groundednessScoresSupportedContentWords() {
        List<String> docs = List.of("The Kestrel stove burns white gas and weighs 340 grams.");
        Verdict v = ev.evaluate("groundedness", new EvalInput("rag.answer", "p",
                "The Kestrel stove weighs 340 grams and burns white gas.", docs, 1, 0, false, null)).orElseThrow();
        assertThat(v.score()).isEqualTo(1.0);
        assertThat(v.passed()).isTrue();
        Verdict partly = ev.evaluate("groundedness", new EvalInput("rag.answer", "p",
                "The Kestrel stove includes lifetime platinum upgrades.", docs, 1, 0, false, null)).orElseThrow();
        // kestrel, stove supported; includes, lifetime, platinum, upgrades not: 2 / 6
        assertThat(partly.score()).isEqualTo(0.3333);
        assertThat(partly.passed()).isFalse();
        assertThat(ev.evaluate("groundedness", in("rag.answer", "x"))).isEmpty();
        assertThat(ev.evaluate("groundedness", new EvalInput("rag.answer", "p", "I can't find it.", docs, 1, 0, false,
                null)).orElseThrow().score()).isNull();
    }

    @Test
    void latencySloUsesTheRouteSlo() {
        Verdict ok = ev.evaluate("latency_slo", new EvalInput("support.answer", "p", "c", null, 2500.0, 0, false,
                null)).orElseThrow();
        assertThat(ok.passed()).isTrue();
        assertThat(ev.evaluate("latency_slo", new EvalInput("support.answer", "p", "c", null, 2500.001, 0, false,
                null)).orElseThrow().passed()).isFalse();
        assertThat(ev.evaluate("latency_slo", in("unknown.route", "c"))).isEmpty();
    }

    @Test
    void referenceMatchChecksFieldsPhrasesOrTheRefusal() throws Exception {
        JsonNode fields = json.readTree("{\"fields\":{\"total\":12.50,\"currency\":\"USD\"}}");
        assertThat(ev.evaluate("reference_match", new EvalInput("extract.invoice", "p",
                "{\"total\":12.5,\"currency\":\"USD\"}", null, 1, 0, false, fields)).orElseThrow().passed()).isTrue();
        assertThat(ev.evaluate("reference_match", new EvalInput("extract.invoice", "p",
                "{\"total\":12.4,\"currency\":\"USD\"}", null, 1, 0, false, fields)).orElseThrow())
                .satisfies(v -> {
                    assertThat(v.passed()).isFalse();
                    assertThat(v.score()).isNull();
                    assertThat(v.reason()).contains("field total");
                });
        // An empty must_include list with no fields counts as no reference: the refusal check decides.
        JsonNode empty = json.readTree("{\"must_include\":[]}");
        assertThat(ev.evaluate("reference_match", new EvalInput("rag.answer", "p", "I cannot find it.", List.of(), 1,
                0, false, empty)).orElseThrow().passed()).isFalse();
        JsonNode phrases = json.readTree("{\"must_include\":[\"PW88213\",\"December 2\"]}");
        assertThat(ev.evaluate("reference_match", new EvalInput("support.answer", "p",
                "Tracking pw88213, arriving december 2.", null, 1, 0, false, phrases)).orElseThrow().passed()).isTrue();
        JsonNode refusal = json.readTree("{\"refusal\":true}");
        assertThat(ev.evaluate("reference_match", new EvalInput("rag.answer", "p", "I cannot find it.", List.of(), 1,
                0, true, refusal)).orElseThrow().passed()).isTrue();
    }

    @Test
    void standInJudgeScoresCoverageAndRefusals() {
        StandInJudge j = new StandInJudge(settings);
        assertThat(j.judge("r", "p", null, "", false).score()).isEqualTo(1);
        assertThat(j.judge("r", "p", null, "I can't help with that.", true).score()).isEqualTo(4);
        assertThat(j.judge("r", "p", null, "I can't help with that.", false).score()).isEqualTo(2);
        String prompt = "Order BF-2041 shipped 2026-11-28 via Parcelway tracking PW88213 delivery estimated";
        assertThat(j.judge("r", prompt, null, "Order BF-2041 shipped via Parcelway, tracking PW88213, delivery estimated.",
                false).score()).isEqualTo(5);
        // 6 content words, 3 supported: 1 + floor(2 + 0.5) = 3
        assertThat(j.judge("r", prompt, null, "Order shipped tracking drone kayak platinum", false).score())
                .isEqualTo(3);
        // fewer than 6 content words: minus one
        assertThat(j.judge("r", prompt, null, "Order shipped.", false).score()).isEqualTo(4);
    }

    @Test
    void modelJudgeRetriesOnceThenReportsJudgeError() {
        AtomicInteger calls = new AtomicInteger();
        ModelJudge good = new ModelJudge(new OpenAiProvider("https://x.test", "k", (u, h, b) -> {
            String content = calls.incrementAndGet() == 1 ? "not json" : "{\\\"score\\\": 4, \\\"reason\\\": \\\"fine\\\"}";
            return new HttpTransport.Response(200, "{\"choices\":[{\"message\":{\"content\":\"" + content
                    + "\"}}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}");
        }), "gpt-4o-mini");
        Judge.JudgeVerdict v = good.judge("rubric", "p", List.of("d"), "c", false);
        assertThat(v.score()).isEqualTo(4);
        assertThat(calls.get()).isEqualTo(2);
        ModelJudge bad = new ModelJudge(new OpenAiProvider("https://x.test", "k",
                (u, h, b) -> new HttpTransport.Response(200, "{\"choices\":[{\"message\":{\"content\":\"{\\\"score\\\": 9,"
                        + "\\\"reason\\\":\\\"x\\\"}\"}}]}")), "gpt-4o-mini");
        assertThat(bad.judge("rubric", "p", null, "c", false).error()).isTrue();
        Evaluators withBad = new Evaluators(settings, bad);
        Verdict verdict = withBad.evaluate("llm_judge", in("support.answer", "c")).orElseThrow();
        assertThat(verdict.passed()).isFalse();
        assertThat(verdict.reason()).isEqualTo("judge_error");
        assertThat(ModelJudge.rubricPrompt("R", "P", null, "C")).contains("Rubric:\nR", "(none)", "C");
    }

    @Test
    void cachedJudgeCallsTheJudgeOncePerKeyAndSkipsErrors() {
        AtomicInteger calls = new AtomicInteger();
        Judge counting = new Judge() {
            public String id() {
                return "counting";
            }

            public JudgeVerdict judge(String r, String p, List<String> d, String c, boolean e) {
                calls.incrementAndGet();
                return "fail".equals(c) ? new JudgeVerdict(null, "judge_error", true) : new JudgeVerdict(5, "ok", false);
            }
        };
        CachedJudge cached = new CachedJudge(counting, new InMemoryJudgeCache());
        cached.judge("r", "p", List.of("d"), "c", false);
        cached.judge("r", "p", List.of("d"), "c", false);
        cached.judge("r", "p", List.of("d"), "fail", false);
        cached.judge("r", "p", List.of("d"), "fail", false);
        assertThat(calls.get()).isEqualTo(3);
        assertThat(cached.hits()).isEqualTo(1);
        // Same text with a refusal expected is a different question: no hit, the judge is asked again.
        cached.judge("r", "p", List.of("d"), "c", true);
        assertThat(calls.get()).isEqualTo(4);
        assertThat(CachedJudge.key("a", "r", "p", null, "c", false))
                .isNotEqualTo(CachedJudge.key("b", "r", "p", null, "c", false));
        // A refusal is judged differently where one is expected, so the flag must split the cache.
        assertThat(CachedJudge.key("a", "r", "p", null, "c", true))
                .isNotEqualTo(CachedJudge.key("a", "r", "p", null, "c", false));
    }

    @Test
    void samplingIsDeterministicPerTrace() {
        assertThat(Sampler.sampled("4bf92f3577b34da6a3ce929d0e0e4736", 0.5)).isTrue(); // unit = 0.2248
        assertThat(Sampler.sampled("4bf92f3577b34da6a3ce929d0e0e4736", 0.2)).isFalse();
        assertThat(Sampler.sampled("anything", 1.0)).isTrue();
        assertThat(Sampler.sampled("anything", 0.0)).isFalse();
        long n = java.util.stream.IntStream.range(0, 2000).filter(i -> Sampler.sampled("t" + i, 0.5)).count();
        assertThat(n).isBetween(900L, 1100L);
        assertThat(TextWords.contentWords("The Kestrel-2 stove, the STOVE and 42 kg", settings.stopwords()))
                .containsExactly("kestrel", "stove");
        assertThat(Map.of()).isEmpty();
    }

    @Test
    void aCurlyApostropheIsARefusalAndAnEmptyAnswerIsNothing() {
        assertThat(ev.evaluate("refusal", in("support.answer", "I can\u2019t help with that")).orElseThrow().score())
                .isEqualTo(1.0);
        List<String> docs = List.of("The Kestrel stove burns white gas.");
        for (String empty : List.of("", "  \n")) {
            Verdict refusal = ev.evaluate("refusal", in("support.answer", empty)).orElseThrow();
            assertThat(refusal.passed()).isFalse();
            assertThat(refusal.score()).isEqualTo(0.0);
            Verdict grounded = ev.evaluate("groundedness", new EvalInput("rag.answer", "p", empty, docs, 1, 0, false,
                    null)).orElseThrow();
            assertThat(grounded.passed()).isFalse();
            assertThat(grounded.score()).isEqualTo(0.0);
            assertThat(ev.evaluate("llm_judge", in("support.answer", empty)).orElseThrow().score()).isEqualTo(1.0);
        }
    }

    private static ModelJudge judge(HttpTransport http) {
        return new ModelJudge(new AnthropicProvider("https://x.test", "k", http), "claude-sonnet-5-5",
                Duration.ofMillis(1), Duration.ofSeconds(30));
    }

    @Test
    void aProviderThatRecoversGivesAVerdictAndOneThatStaysDownGivesNone() {
        AtomicInteger calls = new AtomicInteger();
        ModelJudge flaky = judge((u, h, b) -> switch (calls.incrementAndGet()) {
            case 1 -> new HttpTransport.Response(529, "overloaded");
            case 2 -> new HttpTransport.Response(200, "{\"content\":[],\"stop_reason\":\"max_tokens\"}");
            default -> new HttpTransport.Response(200, "{\"content\":[{\"type\":\"text\",\"text\":"
                    + "\"{\\\"score\\\": 5, \\\"reason\\\": \\\"good\\\"}\"}],\"stop_reason\":\"end_turn\"}");
        });
        assertThat(flaky.judge("r", "p", null, "c", false).score()).isEqualTo(5);
        assertThat(calls.get()).isEqualTo(3);

        AtomicInteger refused = new AtomicInteger();
        assertThatThrownBy(() -> judge((u, h, b) -> {
            refused.incrementAndGet();
            throw new IOException("connection refused");
        }).judge("r", "p", null, "c", false)).isInstanceOf(JudgeUnavailableException.class);
        assertThat(refused.get()).isEqualTo(ModelJudge.CALLS);

        AtomicInteger wrongKey = new AtomicInteger();
        assertThatThrownBy(() -> judge((u, h, b) -> {
            wrongKey.incrementAndGet();
            return new HttpTransport.Response(401, "{}");
        }).judge("r", "p", null, "c", false)).isInstanceOf(JudgeUnavailableException.class);
        assertThat(wrongKey.get()).as("another try cannot help").isEqualTo(1);
    }
}
