package dev.akdubey.llmgateway.api;

import static org.hamcrest.Matchers.hasItem;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;

/**
 * Tests for audit entries on success and rejection, admin-only audit access and
 * per-tenant usage.
 *
 * @author Animesh Kumar Dubey
 */
class AuditAndUsageTest extends AbstractApiTest {

    @Test
    void successfulChatWritesAuditEntry() throws Exception {
        String requestId = chat(ALPHA, "fast", "audit me please")
                .andExpect(status().isOk())
                .andReturn().getResponse().getHeader("X-Request-Id");

        mvc.perform(get("/v1/admin/audit").param("tenantId", "alpha").param("limit", "1000").header("X-Admin-Key", ADMIN))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.requestId == '" + requestId + "')].model").value(hasItem("fast")))
                .andExpect(jsonPath("$[?(@.requestId == '" + requestId + "')].provider").value(hasItem("echo")))
                .andExpect(jsonPath("$[?(@.requestId == '" + requestId + "')].status").value(hasItem(200)))
                .andExpect(jsonPath("$[?(@.requestId == '" + requestId + "')].cacheHit").value(hasItem(false)));
    }

    @Test
    void rejectedRequestsAreAuditedToo() throws Exception {
        String requestId = chat("bogus-key", "fast", "who am i")
                .andExpect(status().isUnauthorized())
                .andReturn().getResponse().getHeader("X-Request-Id");

        mvc.perform(get("/v1/admin/audit").param("limit", "1000").header("X-Admin-Key", ADMIN))
                .andExpect(jsonPath("$[?(@.requestId == '" + requestId + "')].tenantId").value(hasItem("unauthenticated")))
                .andExpect(jsonPath("$[?(@.requestId == '" + requestId + "')].status").value(hasItem(401)));
    }

    @Test
    void auditEndpointRequiresAdminKey() throws Exception {
        mvc.perform(get("/v1/admin/audit")).andExpect(status().isUnauthorized());
        mvc.perform(get("/v1/admin/audit").header("X-Admin-Key", ALPHA)).andExpect(status().isUnauthorized());
    }

    @Test
    void usageEndpointReportsCallingTenantOnly() throws Exception {
        chat(BETA, "fast", "count this usage").andExpect(status().isOk());
        mvc.perform(get("/v1/usage").header("X-Api-Key", BETA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("beta"))
                .andExpect(jsonPath("$.monthlyTokenBudget").value(10000000))
                .andExpect(jsonPath("$.requests").isNumber());
    }

    @Test
    void healthEndpointIsUp() throws Exception {
        mvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }
}
