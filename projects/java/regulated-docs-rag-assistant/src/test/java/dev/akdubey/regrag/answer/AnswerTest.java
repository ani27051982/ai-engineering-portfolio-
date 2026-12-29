package dev.akdubey.regrag.answer;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.http.HttpTransport;
import dev.akdubey.regrag.policy.RefusalReason;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * The extractive and misattributing stand-ins, the model output parser, and both HTTP adapters against a mocked
 * transport (no real provider is ever called).
 *
 * @author Animesh Kumar Dubey
 */
class AnswerTest {

    private static List<RankedChunk> hits(String question) {
        return TestEngines.offline().search(question, RetrievalMode.HYBRID, 3, null);
    }

    @Test
    void extractiveStandInCopiesTheBestSentenceVerbatimAndCitesItsSection() {
        String q = "How often are high risk customers reviewed?";
        List<RankedChunk> top = hits(q);
        Generated g = new ExtractiveGenerator().generate(q, top, t -> 1.0);
        assertThat(g.refusal()).isNull();
        AnswerSentence first = g.sentences().getFirst();
        assertThat(first.text()).contains("High risk customers are reviewed every 12 months");
        assertThat(first.markers()).containsExactly(new Marker("kyc-cdd-policy", "3.2"));
        assertThat(first.render()).endsWith("[kyc-cdd-policy \u00a73.2]");
        assertThat(top.getFirst().chunk().text()).contains(first.text());
    }

    @Test
    void extractiveStandInDeclinesWhenNoSentenceCoversTheQuestion() {
        Generated g = new ExtractiveGenerator().generate("zebra quantum", hits("complaint"), t -> 1.0);
        assertThat(g.refusal()).isEqualTo(RefusalReason.NO_EVIDENCE);
    }

    @Test
    void misattributingStandInCitesTheTopChunkForEverySentence() {
        String q = "Who must approve a relationship that needs enhanced due diligence?";
        List<RankedChunk> top = hits(q);
        Generated g = new MisattributingGenerator().generate(q, top, t -> 1.0);
        Marker topMarker = new Marker(top.getFirst().chunk().docId(), top.getFirst().chunk().section());
        assertThat(g.sentences()).allMatch(s -> s.markers().equals(List.of(topMarker)));
    }

    @Test
    void markersParseStripAndRender() {
        assertThat(Marker.parse(" [kyc-cdd-policy \u00a7 3.2] ")).contains(new Marker("kyc-cdd-policy", "3.2"));
        assertThat(Marker.parse("[S1]")).isEmpty();
        // a made-up reference inside the text is not checked by anything, so it goes too
        assertThat(Marker.strip("Reviewed yearly [GDPR \u00a7 33a] by staff [x]")).isEqualTo(
                "Reviewed yearly  by staff [x]");
        assertThat(Marker.strip("Kept five years [data-retention-policy \u00a72.1].")).isEqualTo("Kept five years .");
    }

    @Test
    void modelOutputMustMatchTheSchemaOrItIsMalformed() {
        Optional<Generated> ok = LlmGenerator.parse("```json\n{\"refused\": false, \"sentences\": [{\"text\": "
                + "\"Reviewed yearly [kyc-cdd-policy \u00a73.2]\", \"citations\": [\"[kyc-cdd-policy \u00a73.2]\"]}]}\n```");
        assertThat(ok).isPresent();
        assertThat(ok.get().sentences().getFirst().text()).isEqualTo("Reviewed yearly");
        assertThat(LlmGenerator.parse("{\"refused\": true, \"sentences\": []}").get().refusal())
                .isEqualTo(RefusalReason.NO_EVIDENCE);
        assertThat(LlmGenerator.parse("not json")).isEmpty();
        assertThat(LlmGenerator.parse("{\"sentences\": []}")).isEmpty();
        assertThat(LlmGenerator.parse("{\"refused\": false, \"sentences\": [{\"text\": \"x\", \"citations\": []}]}"))
                .isEmpty();
        assertThat(LlmGenerator.parse("{\"refused\": false, \"sentences\": [{\"text\": \"x\", \"citations\": [\"S1\"]}]}"))
                .isEmpty();
        assertThat(LlmGenerator.parse(null)).isEmpty();
        assertThat(LlmGenerator.parse("{\"refused\": false, \"sentences\": [{\"text\": \"x \\u0000\", \"citations\": "
                + "[\"[kyc-cdd-policy \u00a73.2]\"]}]}")).isEmpty();
        // nothing but a marker is a reply that cannot be used, not a refusal of the model
        assertThat(LlmGenerator.parse("{\"refused\": false, \"sentences\": [{\"text\": \"[kyc-cdd-policy \u00a73.2]\", "
                + "\"citations\": [\"[kyc-cdd-policy \u00a73.2]\"]}]}")).isEmpty();
        // two sentences in one item are checked one by one
        assertThat(LlmGenerator.parse("{\"refused\": false, \"sentences\": [{\"text\": \"Reviewed yearly. Free for all.\""
                + ", \"citations\": [\"[kyc-cdd-policy \u00a73.2]\"]}]}").get().sentences())
                .extracting(AnswerSentence::text).containsExactly("Reviewed yearly.", "Free for all.");
    }

    @Test
    void llmGeneratorTurnsFailuresAndMalformedOutputIntoRefusals() {
        List<RankedChunk> top = hits("complaint acknowledged");
        ChatModel failing = new ChatModel() {
            public String name() {
                return "fake";
            }

            public String complete(String system, String user) {
                throw new LlmException("down");
            }
        };
        assertThat(new LlmGenerator(failing).generate("q", top, t -> 1).refusal())
                .isEqualTo(RefusalReason.UNSUPPORTED_ANSWER);
        ChatModel garbage = new ChatModel() {
            public String name() {
                return "fake";
            }

            public String complete(String system, String user) {
                assertThat(system).contains("cite").contains("refuse");
                assertThat(user).startsWith("Sources:").contains("Question: q");
                return "Sure! Here is the answer.";
            }
        };
        Generated g = new LlmGenerator(garbage).generate("q", top, t -> 1);
        assertThat(g.refusal()).isEqualTo(RefusalReason.UNSUPPORTED_ANSWER);
        assertThat(g.detail()).isEqualTo("malformed model output");
    }

    /** Records requests and answers with a canned response. */
    static final class FakeTransport implements HttpTransport {
        final List<URI> uris = new ArrayList<>();
        final List<Map<String, String>> headers = new ArrayList<>();
        final List<String> bodies = new ArrayList<>();
        final Response response;

        FakeTransport(int status, String body) {
            this.response = new Response(status, body);
        }

        @Override
        public Response post(URI uri, Map<String, String> h, String body, java.time.Duration timeout) {
            uris.add(uri);
            headers.add(h);
            bodies.add(body);
            return response;
        }
    }

    @Test
    void openAiAdapterPostsChatCompletionsInJsonModeAndReadsTheContent() {
        FakeTransport t = new FakeTransport(200, "{\"choices\":[{\"message\":{\"content\":\"{\\\"refused\\\":true}\"}}]}");
        OpenAiChat chat = new OpenAiChat(t, "https://api.openai.com/v1/", "sk-test", "gpt-4o-mini",
                java.time.Duration.ofSeconds(5));
        assertThat(chat.complete("sys", "user")).isEqualTo("{\"refused\":true}");
        assertThat(t.uris.getFirst()).hasToString("https://api.openai.com/v1/chat/completions");
        assertThat(t.headers.getFirst()).containsEntry("Authorization", "Bearer sk-test");
        assertThat(t.bodies.getFirst()).contains("\"json_object\"").contains("\"temperature\":0");
        FakeTransport err = new FakeTransport(500, "{}");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new OpenAiChat(err, "http://x", "k", "m",
                java.time.Duration.ofSeconds(1)).complete("s", "u")).isInstanceOf(ChatModel.LlmException.class)
                .hasMessageContaining("500").hasMessageNotContaining("k");
    }

    @Test
    void anthropicAdapterPostsMessagesWithVersionHeaderAndJoinsTextBlocks() {
        FakeTransport t = new FakeTransport(200,
                "{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"refused\\\":\"},{\"type\":\"text\",\"text\":\"true}\"}]}");
        AnthropicChat chat = new AnthropicChat(t, "https://api.anthropic.com", "key", "claude-sonnet-5-5", 512,
                java.time.Duration.ofSeconds(5));
        assertThat(chat.complete("sys", "user")).isEqualTo("{\"refused\":true}");
        assertThat(t.uris.getFirst()).hasToString("https://api.anthropic.com/v1/messages");
        assertThat(t.headers.getFirst()).containsEntry("anthropic-version", "2023-06-01").containsEntry("x-api-key", "key");
        assertThat(t.bodies.getFirst()).contains("\"system\":\"sys\"").contains("claude-sonnet-5-5");
        assertThat(chat.name()).isEqualTo("anthropic:claude-sonnet-5-5");
        assertThat(t.bodies.getFirst()).doesNotContain("temperature"); // the current models answer 400 to it
    }

    @Test
    void anthropicRepliesThatWereRefusedCutOffOrEmptyAreFailuresAndThinkingIsSkipped() {
        String text = "{\"type\":\"text\",\"text\":\"{}\"}";
        String thinking = "{\"type\":\"thinking\",\"thinking\":\"hm\"}";
        assertThat(reply("{\"stop_reason\":\"end_turn\",\"content\":[" + thinking + "," + text + "]}"))
                .isEqualTo("{}");
        for (String body : List.of("{\"stop_reason\":\"max_tokens\",\"content\":[" + text + "]}",
                "{\"stop_reason\":\"refusal\",\"content\":[]}",
                "{\"stop_reason\":\"something_new\",\"content\":[" + thinking + "]}")) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> reply(body)).as(body)
                    .isInstanceOf(ChatModel.LlmException.class);
        }
    }

    private static String reply(String body) {
        return new AnthropicChat(new FakeTransport(200, body), "https://x", "k", "m", 256,
                java.time.Duration.ofSeconds(1)).complete("s", "u");
    }

    @Test
    void anthropicGeneratorEndToEndOnAMockedTransport() {
        String q = "How often are high risk customers reviewed?";
        List<RankedChunk> top = hits(q);
        String modelJson = "{\"refused\": false, \"sentences\": [{\"text\": \"High risk customers are reviewed every "
                + "12 months.\", \"citations\": [\"[kyc-cdd-policy \u00a73.2]\"]}]}";
        String body = "{\"content\":[{\"type\":\"text\",\"text\":" + com.fasterxml.jackson.databind.node.TextNode
                .valueOf(modelJson) + "}]}";
        LlmGenerator gen = new LlmGenerator(new AnthropicChat(new FakeTransport(200, body), "https://x", "k", "m",
                256, java.time.Duration.ofSeconds(1)));
        Generated g = gen.generate(q, top, t -> 1);
        assertThat(g.sentences()).singleElement().satisfies(s -> {
            assertThat(s.text()).isEqualTo("High risk customers are reviewed every 12 months.");
            assertThat(s.markers()).containsExactly(new Marker("kyc-cdd-policy", "3.2"));
        });
        assertThat(gen.standIn()).isFalse();
    }
}
