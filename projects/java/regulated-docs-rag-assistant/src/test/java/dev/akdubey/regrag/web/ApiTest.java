package dev.akdubey.regrag.web;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/**
 * The HTTP API on the in-memory profile (no services): ask, search, documents, chunks, audit, ingest, eval, stats,
 * health, metrics and error shapes.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {"regrag.generator=extractive", "regrag.pipeline.generator=extractive"})
@AutoConfigureMockMvc
@AutoConfigureObservability
class ApiTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    private JsonNode postJson(String path, String body) throws Exception {
        String out = mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        return json.readTree(out);
    }

    @Test
    void askAnswersWithCitationsAndIsAuditedAndCached() throws Exception {
        String body = "{\"question\":\"How often are high risk customers reviewed?\"}";
        mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON).content(body)
                .header("X-Request-Id", "caller-id-1"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Request-Id", not("caller-id-1")))
                .andExpect(jsonPath("$.refused").value(false))
                .andExpect(jsonPath("$.citations[0].chunk_id").value("kyc-cdd-policy:3.1:3.2:1"))
                .andExpect(jsonPath("$.sentences[0].markers[0]").value("[kyc-cdd-policy \u00a73.2]"))
                .andExpect(jsonPath("$.generator_stand_in").value(true))
                .andExpect(jsonPath("$.cached").value(false));
        JsonNode second = postJson("/v1/ask", body);
        assertThatCached(second);
        mvc.perform(get("/v1/audit/" + second.path("request_id").asText())).andExpect(status().isOk())
                .andExpect(jsonPath("$.question").value("How often are high risk customers reviewed?"))
                .andExpect(jsonPath("$.citations[0].chunk_id").value("kyc-cdd-policy:3.1:3.2:1"));
        mvc.perform(get("/v1/audit?limit=5")).andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(greaterThan(0)));
        mvc.perform(get("/v1/stats")).andExpect(status().isOk())
                .andExpect(jsonPath("$.documents[0].doc_id").exists());
    }

    private static void assertThatCached(JsonNode n) {
        org.assertj.core.api.Assertions.assertThat(n.path("cached").asBoolean()).isTrue();
    }

    @Test
    void personalDataIsRefusedAndNeverEchoedOrStored() throws Exception {
        String card = "4539 1488 0343 6467";
        String id = mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON)
                .content("{\"question\":\"Why was card " + card + " declined?\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.refusal_reason").value("PII_DETECTED"))
                .andExpect(content().string(not(containsString("4539"))))
                .andReturn().getResponse().getHeader("X-Request-Id");
        mvc.perform(get("/v1/audit/" + id)).andExpect(jsonPath("$.question_redacted").value(true))
                .andExpect(content().string(not(containsString("4539"))));
    }

    @Test
    void searchShowsLexicalDenseAndFusedRanks() throws Exception {
        JsonNode r = postJson("/v1/search", "{\"query\":\"complaint final response deadline\",\"k\":5}");
        org.assertj.core.api.Assertions.assertThat(r.path("mode").asText()).isEqualTo("hybrid");
        org.assertj.core.api.Assertions.assertThat(r.path("hits")).hasSize(5);
        JsonNode top = r.path("hits").get(0);
        org.assertj.core.api.Assertions.assertThat(top.path("doc_id").asText()).isEqualTo("complaints-handling");
        org.assertj.core.api.Assertions.assertThat(top.has("lexical") && top.has("dense")).isTrue();
        mvc.perform(post("/v1/search").contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"x\",\"k\":99}"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("invalid_request"));
        mvc.perform(post("/v1/search").contentType(MediaType.APPLICATION_JSON)
                .content("{\"query\":\"x\",\"mode\":\"magic\"}")).andExpect(status().isBadRequest());
    }

    @Test
    void documentsShowWhichVersionIsInForce() throws Exception {
        mvc.perform(get("/v1/documents")).andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.doc_id=='data-retention-policy' && @.version=='1.0')].in_force")
                        .value(false))
                .andExpect(jsonPath("$[?(@.doc_id=='data-retention-policy' && @.version=='1.0')].superseded_by")
                        .value("data-retention-policy:2.0"));
        mvc.perform(get("/v1/documents?as_of=2023-01-01"))
                .andExpect(jsonPath("$[?(@.doc_id=='data-retention-policy' && @.version=='1.0')].in_force")
                        .value(true));
    }

    @Test
    void chunkTextAndNotFound() throws Exception {
        mvc.perform(get("/v1/chunks/kyc-cdd-policy:3.1:3.2:1")).andExpect(status().isOk())
                .andExpect(jsonPath("$.text").value(containsString("12 months")));
        mvc.perform(get("/v1/chunks/nope:1:1:1")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("not_found"))
                .andExpect(jsonPath("$.request_id").exists());
    }

    @Test
    void ingestAddsANewVersionThatSupersedesTheOldOne() throws Exception {
        String md = """
                ---
                doc_id: test-fixture-policy
                title: Fixture Policy
                version: 1.0
                effective_date: 2024-01-01
                owner: Fictional Test Office
                ---

                ## 1 Purpose

                Fixture widgets are inspected every 9 days by the fictional test office.
                """;
        JsonNode r = postJson("/v1/ingest", json.writeValueAsString(java.util.Map.of("markdown", md)));
        org.assertj.core.api.Assertions.assertThat(r.path("versions").toString()).contains("test-fixture-policy");
        org.assertj.core.api.Assertions.assertThat(r.path("documents").asInt()).isEqualTo(10);
        mvc.perform(get("/v1/chunks/test-fixture-policy:1.0:1:1")).andExpect(status().isOk());
        mvc.perform(post("/v1/ingest").contentType(MediaType.APPLICATION_JSON)
                .content("{\"markdown\":\"no front matter\"}")).andExpect(status().isBadRequest());
        postJson("/v1/ingest", "{}"); // re-indexing the folder adds its versions and keeps the upload
        mvc.perform(get("/v1/chunks/test-fixture-policy:1.0:1:1")).andExpect(status().isOk());
    }

    @Test
    void evalRunsAndIsKeptAsTheLastReport() throws Exception {
        JsonNode r = postJson("/v1/eval/run", "{\"config\":\"default\",\"k\":5}");
        org.assertj.core.api.Assertions.assertThat(r.path("counts").path("items").asInt()).isEqualTo(79);
        org.assertj.core.api.Assertions.assertThat(r.path("per_question")).hasSize(79);
        mvc.perform(get("/v1/eval/last")).andExpect(status().isOk())
                .andExpect(jsonPath("$.config.name").value("default"));
        mvc.perform(post("/v1/eval/run").contentType(MediaType.APPLICATION_JSON).content("{\"config\":\"nope\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void healthReadinessAndMetrics() throws Exception {
        mvc.perform(get("/healthz")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("ok"));
        mvc.perform(get("/readyz")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("ready"))
                .andExpect(jsonPath("$.index").value("in-memory"))
                .andExpect(jsonPath("$.corpus_version").exists());
        postJson("/v1/ask", "{\"question\":\"What makes an incident severity 1?\"}");
        mvc.perform(get("/metrics")).andExpect(status().isOk())
                .andExpect(content().string(containsString("regrag_answers_total")));
    }

    @Test
    void malformedBodiesGetAJsonError() throws Exception {
        mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON).content("{\"question\":\"\"}"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("invalid_request"));
        mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON).content("{oops"))
                .andExpect(status().isBadRequest());
    }
}
