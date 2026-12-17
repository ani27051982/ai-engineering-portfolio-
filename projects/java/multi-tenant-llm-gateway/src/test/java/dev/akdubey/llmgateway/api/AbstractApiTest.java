package dev.akdubey.llmgateway.api;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

/**
 * All API tests share one Spring context (same configuration), so each test
 * uses its own tenant or a unique prompt to stay independent of the others.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
abstract class AbstractApiTest {

    static final String ALPHA = "alpha-test-key";
    static final String BETA = "beta-test-key";
    static final String ADMIN = "test-admin-key";

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    ResultActions chat(String apiKey, Map<String, Object> body) throws Exception {
        var request = post("/v1/chat").contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(body));
        if (apiKey != null) {
            request.header("X-Api-Key", apiKey);
        }
        return mvc.perform(request);
    }

    ResultActions chat(String apiKey, String model, String prompt) throws Exception {
        return chat(apiKey, Map.of("model", model, "messages", List.of(Map.of("role", "user", "content", prompt))));
    }

    ResultActions ingest(String apiKey, String tenantId, String documentId, String text) throws Exception {
        return mvc.perform(post("/v1/tenants/" + tenantId + "/documents")
                .header("X-Api-Key", apiKey)
                .contentType(MediaType.APPLICATION_JSON)
                .content(json.writeValueAsString(Map.of("documentId", documentId, "text", text))));
    }
}
