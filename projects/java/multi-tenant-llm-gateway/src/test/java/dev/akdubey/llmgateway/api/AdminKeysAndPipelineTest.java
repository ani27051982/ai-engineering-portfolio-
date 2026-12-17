package dev.akdubey.llmgateway.api;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

/**
 * Tests that an issued API key authenticates as its tenant and the pipeline
 * view shows the sink.
 *
 * @author Animesh Kumar Dubey
 */
class AdminKeysAndPipelineTest extends AbstractApiTest {

    @Test
    void issuedKeyAuthenticatesAsItsTenant() throws Exception {
        String body = mvc.perform(post("/v1/admin/tenants/beta/api-keys").header("X-Admin-Key", ADMIN)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"label\":\"rotation-test\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.tenantId").value("beta"))
                .andExpect(jsonPath("$.keyId").exists())
                .andReturn().getResponse().getContentAsString();
        String apiKey = json.readTree(body).get("apiKey").asText();

        mvc.perform(get("/v1/usage").header("X-Api-Key", apiKey))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("beta"));
    }

    @Test
    void issuingForAnUnknownTenantIs404AndNeedsTheAdminKey() throws Exception {
        mvc.perform(post("/v1/admin/tenants/nobody/api-keys").header("X-Admin-Key", ADMIN))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("unknown_tenant"));
        mvc.perform(post("/v1/admin/tenants/beta/api-keys").header("X-Admin-Key", ALPHA))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void pipelineViewShowsTheOfflineSink() throws Exception {
        String body = mvc.perform(get("/v1/admin/pipeline").header("X-Admin-Key", ADMIN))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode node = json.readTree(body);
        org.assertj.core.api.Assertions.assertThat(node.get("dispatcher").get("sink").asText()).isEqualTo("none");
        org.assertj.core.api.Assertions.assertThat(node.has("kafka")).isFalse();
    }
}
