package dev.akdubey.llmgateway.api;

import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;

/**
 * Tests that repeated prompts are served from the response cache, scoped per
 * tenant.
 *
 * @author Animesh Kumar Dubey
 */
class CacheTest extends AbstractApiTest {

    @Test
    void repeatedPromptIsServedFromCache() throws Exception {
        chat(ALPHA, "fast", "What is a token bucket?")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.cached").value(false));
        chat(ALPHA, "fast", "  what is a   TOKEN bucket?  ")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.cached").value(true))
                .andExpect(jsonPath("$.provider").value("echo"))
                .andExpect(jsonPath("$.usage.totalTokens").value(0));
    }

    @Test
    void cacheIsScopedPerTenant() throws Exception {
        chat(ALPHA, "fast", "shared question about caching scope").andExpect(jsonPath("$.cached").value(false));
        chat(BETA, "fast", "shared question about caching scope").andExpect(jsonPath("$.cached").value(false));
    }
}
