package dev.akdubey.llmgateway.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageEventSink;
import dev.akdubey.llmgateway.usage.UsageSchema;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

/** The usage event each request hands to the sink (what Kafka or Postgres would receive).
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {"gateway.pricing.models.echo-fast.input-per-million=0.50",
        "gateway.pricing.models.echo-fast.output-per-million=1.50"})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class UsageEventsTest {

    static final List<UsageEvent> EVENTS = new CopyOnWriteArrayList<>();

    @TestConfiguration
    static class CapturingSink {
        @Bean
        @Primary
        UsageEventSink capturingSink() {
            return EVENTS::add;
        }
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    private UsageEvent chat(String apiKey, String prompt, int expectedStatus) throws Exception {
        String requestId = mvc.perform(post("/v1/chat").header("X-Api-Key", apiKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("model", "fast",
                                "messages", List.of(Map.of("role", "user", "content", prompt))))))
                .andExpect(status().is(expectedStatus))
                .andReturn().getResponse().getHeader("X-Request-Id");
        return EVENTS.stream().filter(e -> e.requestId().equals(requestId)).findFirst().orElseThrow();
    }

    @Test
    void servedChatIsBillableWithTokensCostAndProviderModel() throws Exception {
        UsageEvent e = chat("alpha-test-key", "price this request please", 200);

        assertThat(e.tenantId()).isEqualTo("alpha");
        assertThat(e.billable()).isTrue();
        assertThat(e.providerModel()).isEqualTo("echo-fast");
        assertThat(e.totalTokens()).isEqualTo(e.promptTokens() + e.completionTokens()).isPositive();
        BigDecimal expected = new BigDecimal("0.50").multiply(BigDecimal.valueOf(e.promptTokens()))
                .add(new BigDecimal("1.50").multiply(BigDecimal.valueOf(e.completionTokens())))
                .divide(BigDecimal.valueOf(1_000_000));
        assertThat(e.costUsd()).isEqualByComparingTo(expected);
        assertThat(new UsageSchema().validate(json.valueToTree(e))).isEmpty();
    }

    @Test
    void rejectedRequestIsAuditedButNotBillable() throws Exception {
        UsageEvent e = chat("bogus", "who am i", 401);

        assertThat(e.tenantId()).isEqualTo(UsageEvent.UNAUTHENTICATED);
        assertThat(e.billable()).isFalse();
        assertThat(e.status()).isEqualTo(401);
        assertThat(e.totalTokens()).isZero();
    }

    @Test
    void cacheHitIsBillableAtZeroTokens() throws Exception {
        chat("beta-test-key", "cache hit billing check", 200);
        UsageEvent hit = chat("beta-test-key", "Cache hit billing check", 200);

        assertThat(hit.cacheHit()).isTrue();
        assertThat(hit.billable()).isTrue();
        assertThat(hit.totalTokens()).isZero();
        assertThat(hit.costUsd()).isEqualByComparingTo(BigDecimal.ZERO);
    }

    /** The caller picks the model name and the path; whatever they are, the event has to fit its schema. */
    @Test
    void refusedRequestWithAnOverlongModelOrPathStillFitsTheSchema() throws Exception {
        mvc.perform(post("/v1/chat").header("X-Api-Key", "alpha-test-key").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"model\":\"nul\\u0000" + "m".repeat(200)
                                + "\",\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}"))
                .andExpect(status().isForbidden());
        mvc.perform(post("/v1/tenants/" + "t".repeat(600) + "/documents").header("X-Api-Key", "alpha-test-key")
                .contentType(MediaType.APPLICATION_JSON).content("{\"documentId\":\"d\",\"text\":\"x\"}"))
                .andExpect(status().isForbidden());

        List<UsageEvent> refused = EVENTS.stream().filter(e -> e.status() == 403).toList();
        assertThat(refused).hasSize(2).allSatisfy(e ->
                assertThat(new UsageSchema().validate(json.valueToTree(e))).isEmpty());
        assertThat(refused.get(0).model()).hasSize(100).startsWith("nul m");
        assertThat(refused.get(1).path()).hasSize(512);
    }
}
