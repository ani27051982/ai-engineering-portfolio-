package dev.akdubey.llmgateway.api;

import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;

/**
 * Tests for provider fallback on errors and timeouts, and skipping providers
 * without API keys.
 *
 * @author Animesh Kumar Dubey
 */
class RoutingFallbackTest extends AbstractApiTest {

    @Test
    void fallsBackToSecondProviderWhenFirstFails() throws Exception {
        chat(ALPHA, "resilient", "fallback please")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.provider").value("echo"))
                .andExpect(jsonPath("$.providerModel").value("echo-resilient"))
                .andExpect(jsonPath("$.attempts[0].provider").value("failing"))
                .andExpect(jsonPath("$.attempts[0].outcome").value("FAILED"))
                .andExpect(jsonPath("$.attempts[1].outcome").value("OK"));
    }

    @Test
    void fallsBackWhenFirstProviderTimesOut() throws Exception {
        chat(ALPHA, "slow-then-echo", "timeout please")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.provider").value("echo"))
                .andExpect(jsonPath("$.attempts[0].provider").value("slow"))
                .andExpect(jsonPath("$.attempts[0].outcome").value("TIMEOUT"));
    }

    @Test
    void skipsProvidersWithoutApiKeys() throws Exception {
        chat(ALPHA, "fast", "skip openai")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.provider").value("echo"))
                .andExpect(jsonPath("$.attempts[0].provider").value("openai"))
                .andExpect(jsonPath("$.attempts[0].outcome").value("SKIPPED"));
    }

    @Test
    void returns502WhenEveryTargetFails() throws Exception {
        chat(ALPHA, "all-fail", "nobody home")
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.error").value("all_providers_failed"))
                .andExpect(jsonPath("$.details[0]").exists());
    }
}
