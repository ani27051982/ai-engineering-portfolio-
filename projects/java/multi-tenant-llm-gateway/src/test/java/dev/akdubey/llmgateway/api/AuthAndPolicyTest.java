package dev.akdubey.llmgateway.api;

import static org.hamcrest.Matchers.greaterThan;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests for API key auth, model and tool allow lists, rate limits, token
 * budgets and body validation.
 *
 * @author Animesh Kumar Dubey
 */
class AuthAndPolicyTest extends AbstractApiTest {

    @Test
    void missingApiKeyReturns401() throws Exception {
        chat(null, "fast", "hello")
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error").value("unauthorized"))
                .andExpect(jsonPath("$.path").value("/v1/chat"));
    }

    @Test
    void unknownApiKeyReturns401() throws Exception {
        chat("not-a-real-key", "fast", "hello").andExpect(status().isUnauthorized());
    }

    @Test
    void modelOutsideTenantAllowListReturns403() throws Exception {
        chat(BETA, "smart", "hello")
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("model_not_allowed"));
    }

    @Test
    void toolOutsideTenantAllowListReturns403() throws Exception {
        chat(BETA, Map.of("model", "fast",
                "messages", List.of(Map.of("role", "user", "content", "/tool current_time")),
                "tools", List.of("current_time")))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("tool_not_allowed"));
    }

    @Test
    void unknownToolReturns400() throws Exception {
        chat(ALPHA, Map.of("model", "fast",
                "messages", List.of(Map.of("role", "user", "content", "hi")),
                "tools", List.of("rm_rf")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("unknown_tool"));
    }

    @Test
    void requestsOverPerMinuteQuotaReturn429WithRetryAfter() throws Exception {
        String key = "limited-test-key";
        chat(key, "fast", "quota one").andExpect(status().isOk());
        chat(key, "fast", "quota two").andExpect(status().isOk());
        chat(key, "fast", "quota three")
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.error").value("rate_limited"))
                .andExpect(header().exists("Retry-After"))
                .andExpect(result -> {
                    long retryAfter = Long.parseLong(result.getResponse().getHeader("Retry-After"));
                    org.assertj.core.api.Assertions.assertThat(retryAfter).isGreaterThan(0);
                });
    }

    @Test
    void exhaustedMonthlyTokenBudgetReturns429() throws Exception {
        String key = "tiny-test-key";
        chat(key, "fast", "this prompt uses up most of the forty token budget in one go")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.usage.totalTokens").value(greaterThan(20)));
        chat(key, "fast", "and this one should be rejected")
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.error").value("token_budget_exceeded"))
                .andExpect(header().exists("Retry-After"));
    }

    @Test
    void invalidBodyReturns400WithFieldDetails() throws Exception {
        chat(ALPHA, Map.of("model", "fast", "messages", List.of()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("validation_failed"))
                .andExpect(jsonPath("$.details[0]").exists());
    }
}
