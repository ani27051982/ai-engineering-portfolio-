package dev.akdubey.regrag.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Dense-only mode has nothing to fall back on when the embedding service fails: the question gets a 503, and an audit
 * record all the same.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {"regrag.pipeline.generator=extractive", "regrag.pipeline.ask-mode=dense",
        "regrag.embedding.provider=voyage", "regrag.embedding.dimensions=512", "VOYAGE_API_KEY=test-key"})
@AutoConfigureMockMvc
@Import(ProviderFailureApiTest.Fakes.class)
class DenseOutageApiTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    @Autowired
    ProviderFailureApiTest.FakeProviders providers;

    @Test
    void aQuestionThatCannotBeEmbeddedIsUnavailableAndStillAudited() throws Exception {
        providers.embeddingStatus = 503;
        MockHttpServletResponse r = mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON)
                .content("{\"question\":\"How often are high risk customers reviewed?\"}")).andReturn().getResponse();
        assertThat(r.getStatus()).isEqualTo(503);
        String id = json.readTree(r.getContentAsString()).path("request_id").asText();
        JsonNode audit = json.readTree(mvc.perform(get("/v1/audit/" + id)).andReturn().getResponse()
                .getContentAsString());
        assertThat(audit.path("question").asText()).startsWith("How often");
        assertThat(audit.path("refused").asBoolean()).isTrue();
        assertThat(audit.path("detail").asText()).isEqualTo("embedding service failed");
    }
}
