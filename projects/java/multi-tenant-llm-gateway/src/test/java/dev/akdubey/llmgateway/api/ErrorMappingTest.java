package dev.akdubey.llmgateway.api;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

/** Mistakes of the caller are 4xx answers with a code, never a 500.
 *
 * @author Animesh Kumar Dubey
 */
class ErrorMappingTest extends AbstractApiTest {

    @Test
    void wrongMethodAndContentTypeKeepTheirStatus() throws Exception {
        mvc.perform(get("/v1/chat").header("X-Api-Key", ALPHA))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(header().string("Allow", "POST"))
                .andExpect(jsonPath("$.error").value("method_not_allowed"));
        mvc.perform(post("/v1/chat").header("X-Api-Key", ALPHA).contentType(MediaType.TEXT_PLAIN).content("hi"))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.error").value("unsupported_media_type"));
    }

    @Test
    void wrongParameterTypeAndNullMessageAreValidationErrors() throws Exception {
        mvc.perform(get("/v1/usage/records").param("limit", "abc").header("X-Api-Key", ALPHA))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.details[0]").value(containsString("limit")));
        mvc.perform(post("/v1/chat").header("X-Api-Key", ALPHA).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"model\":\"fast\",\"messages\":[null]}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("validation_failed"));
    }

    @Test
    void nulCharacterIsRefusedInDocuments() throws Exception {
        ingest(ALPHA, "alpha", "nul-text", "before\0after")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.details[0]").value(containsString("NUL")));
        ingest(ALPHA, "alpha", "nul\0id", "text").andExpect(status().isBadRequest());
        ingest(ALPHA, "alpha", "my file (v2).pdf", "Any other id\nis accepted.").andExpect(status().isCreated());
    }

    @Test
    void nulCharacterIsRefusedInTheAuditFilter() throws Exception {
        mvc.perform(get("/v1/admin/audit").param("tenantId", "al\0pha").header("X-Admin-Key", ADMIN))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(containsString("tenantId must not contain the NUL")));
    }

    @Test
    void keyLabelsAreCheckedAndANullLabelGetsTheDefault() throws Exception {
        for (String label : new String[] {"\"config\"", "\"a\\u0000b\""}) {
            mvc.perform(post("/v1/admin/tenants/beta/api-keys").header("X-Admin-Key", ADMIN)
                            .contentType(MediaType.APPLICATION_JSON).content("{\"label\":" + label + "}"))
                    .andExpect(status().isBadRequest());
        }
        mvc.perform(post("/v1/admin/tenants/beta/api-keys").header("X-Admin-Key", ADMIN)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"label\":null}"))
                .andExpect(status().isCreated());
    }

    @Test
    void bodyOverTheLimitIs413AndAudited() throws Exception {
        String requestId = chat(ALPHA, "fast", "x".repeat(3_000_000))
                .andExpect(status().isPayloadTooLarge())
                .andExpect(jsonPath("$.error").value("request_too_large"))
                .andReturn().getResponse().getHeader("X-Request-Id");
        mvc.perform(get("/v1/admin/audit").param("limit", "1000").header("X-Admin-Key", ADMIN))
                .andExpect(jsonPath("$[?(@.requestId == '" + requestId + "')].status").value(413));
        // Without a key the caller learns nothing about limits.
        chat("bogus", "fast", "x".repeat(3_000_000)).andExpect(status().isUnauthorized());
    }

    @Test
    void largestAllowedDocumentFitsTheLimit() throws Exception {
        // 200,000 characters, each written as a six byte JSON escape.
        String body = "{\"documentId\":\"largest\",\"text\":\"" + "\\u00e9".repeat(200_000) + "\"}";
        mvc.perform(post("/v1/tenants/alpha/documents").header("X-Api-Key", ALPHA)
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated());
    }
}
