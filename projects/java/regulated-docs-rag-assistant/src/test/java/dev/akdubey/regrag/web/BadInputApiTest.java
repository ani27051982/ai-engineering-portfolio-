package dev.akdubey.regrag.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

/**
 * What a caller can get wrong, or try, on the in-memory profile: every failure has the one JSON error shape, none of
 * them repeats the input or changes the corpus, and one caller cannot overwrite another's audit record.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = "regrag.pipeline.generator=extractive")
@AutoConfigureMockMvc
class BadInputApiTest {

    private static final String POLICY = """
            ---
            doc_id: %s
            title: Fixture Policy
            version: %s
            effective_date: %s
            owner: Fictional Test Office
            supersedes: %s
            ---

            ## 1 Purpose

            Fixture widgets are inspected every 9 days by the fictional test office.
            """;

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    private MockHttpServletResponse send(MockHttpServletRequestBuilder request) throws Exception {
        return mvc.perform(request).andReturn().getResponse();
    }

    private MockHttpServletResponse postJson(String path, String body) throws Exception {
        return send(post(path).contentType(MediaType.APPLICATION_JSON).content(body));
    }

    private MockHttpServletResponse ingest(String docId, String version, String effective, String supersedes)
            throws Exception {
        return postJson("/v1/ingest", json.writeValueAsString(Map.of("markdown",
                POLICY.formatted(docId, version, effective, supersedes))));
    }

    private JsonNode error(MockHttpServletResponse response, int status, String code) throws Exception {
        assertThat(response.getStatus()).as(response.getContentAsString()).isEqualTo(status);
        JsonNode body = json.readTree(response.getContentAsString());
        assertThat(body.path("error").asText()).isEqualTo(code);
        assertThat(body.path("message").asText()).isNotBlank();
        assertThat(body.path("request_id").asText()).hasSize(36);
        return body;
    }

    @Test
    void theSameCallerIdTwiceLeavesTwoAuditRecords() throws Exception {
        String[] questions = {"What makes an incident severity 1?", "How often are high risk customers reviewed?"};
        String[] ids = new String[2];
        for (int i = 0; i < 2; i++) {
            MockHttpServletResponse r = send(post("/v1/ask").contentType(MediaType.APPLICATION_JSON)
                    .content(json.writeValueAsString(Map.of("question", questions[i])))
                    .header("X-Request-Id", "same-id-every-time"));
            ids[i] = json.readTree(r.getContentAsString()).path("request_id").asText();
        }
        assertThat(ids[0]).isNotEqualTo(ids[1]);
        for (int i = 0; i < 2; i++) {
            assertThat(send(get("/v1/audit/" + ids[i])).getContentAsString()).contains(questions[i]);
        }
    }

    @Test
    void aMisspeltFieldOrABlankDocumentIsNotAReindexAndReindexingKeepsUploads() throws Exception {
        assertThat(ingest("kept-policy", "1.0", "2024-01-01", "").getStatus()).isEqualTo(200);
        error(postJson("/v1/ingest", "{\"documnet\":\"x\"}"), 400, "invalid_request");
        error(postJson("/v1/ingest", "{\"markdown\":\"  \"}"), 400, "invalid_request");
        assertThat(postJson("/v1/ingest", "{}").getStatus()).isEqualTo(200);
        assertThat(send(post("/v1/ingest")).getStatus()).isEqualTo(200);
        assertThat(send(get("/v1/chunks/kept-policy:1.0:1:1")).getStatus()).isEqualTo(200);
    }

    @Test
    void aLongVersionNumberDoesNotTakeTheAssistantDown() throws Exception {
        assertThat(ingest("stamped-policy", "1.0", "2024-01-01", "").getStatus()).isEqualTo(200);
        assertThat(ingest("stamped-policy", "202504011200", "2024-01-01", "").getStatus()).isEqualTo(200);
        assertThat(postJson("/v1/ask", "{\"question\":\"What makes an incident severity 1?\"}").getStatus())
                .isEqualTo(200);
        error(ingest("stamped-policy", "9".repeat(3000), "2024-01-01", ""), 400, "invalid_request");
        error(ingest("stamped-policy", "3.0", "+12345-01-01", ""), 400, "invalid_request");
        error(ingest("stamped-policy", "3.0", "2024-01-01", "1.0"), 400, "invalid_request");
    }

    @Test
    void supersededByIsShownOnlyOnceTheNewVersionHasTakenEffect() throws Exception {
        assertThat(ingest("renamed-policy", "1.0", "2024-01-01", "").getStatus()).isEqualTo(200);
        assertThat(ingest("successor-policy", "1.0", "2025-01-01", "renamed-policy:1.0").getStatus()).isEqualTo(200);
        JsonNode before = row("2024-06-01");
        assertThat(before.path("in_force").asBoolean()).isTrue();
        assertThat(before.path("superseded_by").isNull()).isTrue();
        JsonNode after = row("2025-06-01");
        assertThat(after.path("in_force").asBoolean()).isFalse();
        assertThat(after.path("superseded_by").asText()).isEqualTo("successor-policy:1.0");
    }

    private JsonNode row(String asOf) throws Exception {
        for (JsonNode n : json.readTree(send(get("/v1/documents?as_of=" + asOf)).getContentAsString())) {
            if (n.path("doc_id").asText().equals("renamed-policy")) {
                return n;
            }
        }
        throw new AssertionError("renamed-policy not listed");
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"question\":\"complaint \\u0000 deadline\"}", "{\"question\":\"complaint \\ud83d deadline\"}",
            "{\"question\":\"complaint deadline\",\"as_of\":\"+999999999-12-31\"}",
            "{\"question\":\"complaint deadline\",\"as_of\":\"0024-06-01\"}",
            "{\"question\":\"complaint deadline\",\"asof\":\"2024-06-01\"}"})
    void textAndDatesThatCannotBeStoredAreABadRequest(String body) throws Exception {
        error(postJson("/v1/ask", body), 400, "invalid_request");
    }

    @Test
    void searchRefusesPersonalDataWithoutRepeatingIt() throws Exception {
        MockHttpServletResponse r = postJson("/v1/search", "{\"query\":\"chargeback on card 4111 1111 1111 1111\"}");
        assertThat(error(r, 400, "invalid_request").path("message").asText()).contains("CARD_NUMBER")
                .doesNotContain("4111");
    }

    @Test
    void frameworkErrorsHaveTheSameShapeAndNoErrorRepeatsTheInput() throws Exception {
        error(send(get("/nope")), 404, "not_found");
        error(send(get("/v1/ask")), 405, "method_not_allowed");
        error(send(post("/v1/ask").contentType(MediaType.TEXT_PLAIN).content("x")), 415, "unsupported_media_type");
        for (MockHttpServletResponse r : new MockHttpServletResponse[] {
                send(get("/v1/documents?as_of=4111111111111111")),
                postJson("/v1/search", "{\"query\":\"x\",\"mode\":\"4111111111111111\"}"),
                postJson("/v1/eval/run", "{\"config\":\"4111111111111111\"}"),
                postJson("/v1/ingest", "{\"markdown\":\"---\\n4111111111111111\\n---\\n\"}"),
                postJson("/v1/ingest", "{\"markdown\":\"x\",\"file_name\":\"4111 1111 1111 1111.md\"}")}) {
            error(r, 400, "invalid_request");
            assertThat(r.getContentAsString()).doesNotContain("4111");
        }
        MockHttpServletResponse chunk = send(get("/v1/chunks/4111111111111111"));
        error(chunk, 404, "not_found");
        assertThat(chunk.getContentAsString()).doesNotContain("4111");
    }
}
