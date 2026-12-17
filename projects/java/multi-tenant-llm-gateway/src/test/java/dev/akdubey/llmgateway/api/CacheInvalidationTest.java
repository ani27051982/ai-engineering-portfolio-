package dev.akdubey.llmgateway.api;

import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests that ingesting a document invalidates the tenant's cached answers.
 *
 * @author Animesh Kumar Dubey
 */
class CacheInvalidationTest extends AbstractApiTest {

    @Test
    void ingestingADocumentInvalidatesTheTenantsCachedAnswers() throws Exception {
        Map<String, Object> question = Map.of("model", "fast", "useRag", true,
                "messages", List.of(Map.of("role", "user", "content", "Which port does the billing service use?")));

        chat(BETA, question).andExpect(jsonPath("$.cached").value(false));
        chat(BETA, question).andExpect(jsonPath("$.cached").value(true));

        ingest(BETA, "beta", "billing-ports", "The billing service listens on port 7443.")
                .andExpect(status().isCreated());

        chat(BETA, question)
                .andExpect(jsonPath("$.cached").value(false))
                .andExpect(jsonPath("$.ragSources[0].documentId").value("billing-ports"));
    }
}
