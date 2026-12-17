package dev.akdubey.llmgateway.api;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.jayway.jsonpath.JsonPath;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The read-only endpoints the web console uses: tenant profile, document list, usage records and breakdown.
 *
 * @author Animesh Kumar Dubey
 */
class ConsoleReadEndpointsTest extends AbstractApiTest {

    @Test
    void tenantProfileShowsTheCallersOwnPolicySorted() throws Exception {
        mvc.perform(get("/v1/tenant").header("X-Api-Key", BETA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("beta"))
                .andExpect(jsonPath("$.allowedModels", contains("fast")))
                .andExpect(jsonPath("$.allowedTools", contains("calculator")))
                .andExpect(jsonPath("$.requestsPerMinute").value(10000))
                .andExpect(jsonPath("$.monthlyTokenBudget").value(10000000));

        mvc.perform(get("/v1/tenant").header("X-Api-Key", ALPHA))
                .andExpect(jsonPath("$.allowedModels",
                        contains("all-fail", "fast", "resilient", "slow-then-echo", "smart")))
                .andExpect(jsonPath("$.allowedTools", contains("calculator", "current_time")));
    }

    @Test
    void readEndpointsRequireAnApiKey() throws Exception {
        for (String path : List.of("/v1/tenant", "/v1/usage/records", "/v1/usage/breakdown",
                "/v1/tenants/alpha/documents")) {
            mvc.perform(get(path)).andExpect(status().isUnauthorized());
            mvc.perform(get(path).header("X-Api-Key", "wrong")).andExpect(status().isUnauthorized());
        }
    }

    @Test
    void documentListShowsOnlyTheTenantsOwnDocuments() throws Exception {
        ingest(ALPHA, "alpha", "console-list-a", "Console listing text for alpha. It has two sentences.")
                .andExpect(status().isCreated());
        ingest(BETA, "beta", "console-list-b", "Console listing text for beta.").andExpect(status().isCreated());

        mvc.perform(get("/v1/tenants/alpha/documents").header("X-Api-Key", ALPHA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].documentId", hasItem("console-list-a")))
                .andExpect(jsonPath("$[*].documentId", not(hasItem("console-list-b"))))
                .andExpect(jsonPath("$[?(@.documentId == 'console-list-a')].chunks", contains(1)))
                .andExpect(jsonPath("$[?(@.documentId == 'console-list-a')].updatedAt").isNotEmpty());

        mvc.perform(get("/v1/tenants/alpha/documents").header("X-Api-Key", BETA))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("tenant_mismatch"));
    }

    @Test
    void usageRecordsListServedRequestsNewestFirstWithCost() throws Exception {
        String first = chat(ALPHA, "fast", "console records first").andExpect(status().isOk())
                .andReturn().getResponse().getHeader("X-Request-Id");
        String hit = chat(ALPHA, "fast", "Console RECORDS first").andExpect(status().isOk())
                .andReturn().getResponse().getHeader("X-Request-Id");

        String body = mvc.perform(get("/v1/usage/records").param("limit", "1000").header("X-Api-Key", ALPHA))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        List<String> ids = JsonPath.read(body, "$[*].requestId");
        org.assertj.core.api.Assertions.assertThat(ids.indexOf(hit)).isLessThan(ids.indexOf(first)).isNotNegative();

        Map<String, Object> served = JsonPath.<List<Map<String, Object>>>read(body,
                "$[?(@.requestId == '" + first + "')]").get(0);
        org.assertj.core.api.Assertions.assertThat(served)
                .containsEntry("model", "fast")
                .containsEntry("provider", "echo")
                .containsEntry("providerModel", "echo-fast")
                .containsEntry("cacheHit", false);
        org.assertj.core.api.Assertions.assertThat(((Number) served.get("totalTokens")).longValue()).isPositive();

        Map<String, Object> cached = JsonPath.<List<Map<String, Object>>>read(body,
                "$[?(@.requestId == '" + hit + "')]").get(0);
        org.assertj.core.api.Assertions.assertThat(cached).containsEntry("cacheHit", true).containsEntry("totalTokens", 0);

        mvc.perform(get("/v1/usage/records").param("limit", "1").header("X-Api-Key", ALPHA))
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].requestId").value(hit));
    }

    @Test
    void rejectedRequestsAreNotUsageRecords() throws Exception {
        String rejected = chat(BETA, "smart", "beta may not use smart").andExpect(status().isForbidden())
                .andReturn().getResponse().getHeader("X-Request-Id");
        mvc.perform(get("/v1/usage/records").param("limit", "1000").header("X-Api-Key", BETA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].requestId", not(hasItem(rejected))));
    }

    @Test
    void breakdownGroupsTheMonthByModelAndProvider() throws Exception {
        chat(ALPHA, "resilient", "console breakdown via fallback").andExpect(status().isOk());
        chat(ALPHA, "fast", "console breakdown fast").andExpect(status().isOk());
        chat(ALPHA, "fast", "console breakdown FAST").andExpect(status().isOk());

        mvc.perform(get("/v1/usage/breakdown").header("X-Api-Key", ALPHA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("alpha"))
                .andExpect(jsonPath("$.period").isString())
                .andExpect(jsonPath("$.rows[?(@.model == 'resilient')].providerModel", hasItem("echo-resilient")))
                .andExpect(jsonPath("$.rows[?(@.model == 'fast' && @.providerModel == 'echo-fast')].requests",
                        everyItem(greaterThanOrEqualTo(2))))
                .andExpect(jsonPath("$.rows[?(@.model == 'fast' && @.providerModel == 'echo-fast')].cacheHits",
                        everyItem(greaterThanOrEqualTo(1))))
                .andExpect(jsonPath("$.rows[*].tenantId").doesNotExist());
    }
}
