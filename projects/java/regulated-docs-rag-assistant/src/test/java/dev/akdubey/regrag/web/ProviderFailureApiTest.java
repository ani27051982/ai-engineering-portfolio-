package dev.akdubey.regrag.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.regrag.http.HttpTransport;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;

/**
 * The service with a hosted model and a hosted embedding endpoint, both played by a fake transport: what the reader
 * gets when the model cites or writes more than the sources say, and when either provider fails.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {"regrag.pipeline.generator=anthropic", "ANTHROPIC_API_KEY=test-key",
        "regrag.embedding.provider=voyage", "regrag.embedding.dimensions=512", "VOYAGE_API_KEY=test-key",
        "regrag.ask-rate-limit-per-minute=0"})
@AutoConfigureMockMvc
class ProviderFailureApiTest {

    private static final String QUESTION = "How often are high risk customers reviewed?";
    // The tests ask it with other punctuation, because the answer cache is shared between them.
    private static final String SUPPORTED = "High risk customers are reviewed every 12 months.";

    /** Plays both providers; a status other than 200 is a failure. */
    static final class FakeProviders implements HttpTransport {
        private final ObjectMapper json = new ObjectMapper();
        volatile int modelStatus = 200;
        volatile int embeddingStatus = 200;
        volatile String modelText = "";
        volatile String stopReason = "end_turn";
        volatile JsonNode lastEmbeddingRequest;

        @Override
        public Response post(URI uri, Map<String, String> headers, String body, Duration timeout) {
            try {
                return uri.getPath().endsWith("/embeddings") ? embeddings(json.readTree(body)) : message();
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }

        private Response message() {
            ObjectNode out = json.createObjectNode().put("stop_reason", stopReason);
            out.putArray("content").addObject().put("type", "text").put("text", modelText);
            return new Response(modelStatus, out.toString());
        }

        private Response embeddings(JsonNode request) {
            lastEmbeddingRequest = request;
            if (embeddingStatus == 0) {
                throw new TransportException("connection refused", null);
            }
            HashingEmbedder hashing = new HashingEmbedder(request.path("output_dimension").asInt());
            ObjectNode out = json.createObjectNode();
            ArrayNode data = out.putArray("data");
            for (JsonNode text : request.path("input")) {
                ArrayNode v = data.addObject().put("index", data.size() - 1).putArray("embedding");
                for (float x : hashing.embed(text.asText())) {
                    v.add(x);
                }
            }
            return new Response(embeddingStatus, out.toString());
        }
    }

    @TestConfiguration
    static class Fakes {
        @Bean
        @Primary
        FakeProviders fakeProviders() {
            return new FakeProviders();
        }
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    @Autowired
    FakeProviders providers;

    @BeforeEach
    void healthy() {
        providers.modelStatus = 200;
        providers.embeddingStatus = 200;
        providers.stopReason = "end_turn";
        says(SUPPORTED, "[kyc-cdd-policy \u00a73.2]");
    }

    /** The model answers with one sentence, or with several: text, citations, text, citations... */
    private void says(String... parts) {
        ObjectNode out = json.createObjectNode().put("refused", false);
        ArrayNode sentences = out.putArray("sentences");
        for (int i = 0; i < parts.length; i += 2) {
            ArrayNode citations = sentences.addObject().put("text", parts[i]).putArray("citations");
            for (String c : parts[i + 1].split("\\|")) {
                citations.add(c);
            }
        }
        providers.modelText = out.toString();
    }

    private MockHttpServletResponse send(String path, String field, String text) throws Exception {
        MockHttpServletResponse r = mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON)
                .content(json.writeValueAsString(Map.of(field, text)))).andReturn().getResponse();
        r.setCharacterEncoding("UTF-8");
        return r;
    }

    private JsonNode ask(String question) throws Exception {
        MockHttpServletResponse r = send("/v1/ask", "question", question);
        assertThat(r.getStatus()).as(r.getContentAsString()).isEqualTo(200);
        return json.readTree(r.getContentAsString());
    }

    @Test
    void onlyMarkersOfSectionsThatSupportTheSentenceReachTheReader() throws Exception {
        says(SUPPORTED, "[kyc-cdd-policy \u00a73.2]|[kyc-cdd-policy \u00a799.9]|[gdpr-regulation \u00a733]");
        JsonNode r = ask(QUESTION + ".");
        assertThat(r.path("answer").asText()).isEqualTo(SUPPORTED + " [kyc-cdd-policy \u00a73.2]");
        assertThat(r.path("sentences").get(0).path("markers")).hasSize(1);
        assertThat(r.path("citations")).hasSize(1);
    }

    @Test
    void removedSentencesAreCountedButTheirTextNeverLeavesTheService() throws Exception {
        String invented = "Every client also receives a free toaster and a bonus of 500 euros.";
        says(SUPPORTED, "[kyc-cdd-policy \u00a73.2]", invented, "[kyc-cdd-policy \u00a73.2]");
        JsonNode r = ask(QUESTION + "!");
        assertThat(r.toString()).contains("12 months").doesNotContain("toaster");
        assertThat(r.path("removed_sentences").asInt()).isEqualTo(1);
        assertThat(r.path("citation_check").asBoolean()).isTrue();
        says(invented, "[kyc-cdd-policy \u00a73.2]");
        JsonNode refused = ask(QUESTION + "!!");
        assertThat(refused.path("refusal_reason").asText()).isEqualTo("UNSUPPORTED_ANSWER");
        assertThat(refused.toString()).doesNotContain("toaster");
        assertThat(refused.path("removed_sentences").asInt()).isEqualTo(1);
    }

    @Test
    void aFailedModelCallIsNotCachedAndTheTextSaysWhatFailed() throws Exception {
        providers.modelStatus = 529;
        JsonNode down = ask(QUESTION + "..");
        assertThat(down.path("refusal_reason").asText()).isEqualTo("UNSUPPORTED_ANSWER");
        assertThat(down.path("answer").asText()).contains("could not be reached");
        providers.modelStatus = 200;
        JsonNode up = ask(QUESTION + "..");
        assertThat(up.path("refused").asBoolean()).isFalse();
        assertThat(up.path("cached").asBoolean()).isFalse();
        assertThat(ask(QUESTION + "..").path("cached").asBoolean()).isTrue();
        providers.stopReason = "max_tokens"; // cut off: whatever came before it is not an answer
        assertThat(ask(QUESTION + "...").path("detail").asText()).isEqualTo("model call failed");
    }

    @Test
    void withoutTheEmbeddingServiceHybridModeRanksByKeywordsAndSaysSo() throws Exception {
        for (int status : new int[] {503, 0}) {
            providers.embeddingStatus = status;
            JsonNode r = ask(QUESTION + "?".repeat(1 + status % 2));
            assertThat(r.path("refused").asBoolean()).isFalse();
            assertThat(r.path("ranking_note").asText()).contains("keywords only");
            JsonNode audit = json.readTree(mvc.perform(get("/v1/audit/" + r.path("request_id").asText())).andReturn()
                    .getResponse().getContentAsString());
            assertThat(audit.path("detail").asText()).contains("keywords only");
            providers.embeddingStatus = 200;
            JsonNode after = ask(QUESTION + "?".repeat(1 + status % 2));
            assertThat(after.path("cached").asBoolean()).isFalse();
            assertThat(after.path("ranking_note").isNull()).isTrue();
        }
    }

    @Test
    void denseSearchWithoutTheEmbeddingServiceIsUnavailableAndQuestionsAreEmbeddedAsQuestions() throws Exception {
        assertThat(send("/v1/search", "query", "complaint deadline").getStatus()).isEqualTo(200);
        assertThat(providers.lastEmbeddingRequest.path("input_type").asText()).isEqualTo("query");
        providers.embeddingStatus = 503;
        MockHttpServletResponse r = mvc.perform(post("/v1/search").contentType(MediaType.APPLICATION_JSON)
                .content("{\"query\":\"complaint deadline\",\"mode\":\"dense\"}")).andReturn().getResponse();
        assertThat(r.getStatus()).isEqualTo(503);
        assertThat(json.readTree(r.getContentAsString()).path("error").asText()).isEqualTo("embedding_unavailable");
    }
}
