package dev.akdubey.ledger.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.akdubey.ledger.store.IdGenerator;
import dev.akdubey.ledger.support.TestRealm;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/**
 * The service configured for Postgres while nothing listens there (no service needed): every call that needs the
 * database is a 503 that tells the client to retry, and only readiness fails, not liveness.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {"spring.datasource.url=jdbc:postgresql://localhost:1/ledger_java",
        "spring.datasource.hikari.connection-timeout=250", "spring.datasource.hikari.initialization-fail-timeout=-1",
        "spring.flyway.enabled=false", "ledger.relay.enabled=false"})
@ActiveProfiles({"postgres", "demo"})
@AutoConfigureMockMvc
class DatabaseDownTest {

    private static final String SIGNED_IN = "Bearer "
            + TestRealm.shared().person("tester", "payments-operator", "finance", "admin");

    @DynamicPropertySource
    static void signIn(DynamicPropertyRegistry registry) {
        registry.add("OIDC_ISSUER_URI", TestRealm.shared()::issuer);
        registry.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
    }

    @Autowired
    MockMvc mvc;
    @Autowired
    IdGenerator ids;

    @Test
    void everyCallAnswers503WithTheRetryAdvice() throws Exception {
        String[][] calls = {
                {"/v1/payments", "application/json", "{\"merchant_id\":\"acme\",\"amount\":1,\"currency\":\"USD\"}"},
                {"/v1/payments/pay_1/capture", "application/json", "{}"},
                {"/v1/merchants", "application/json", "{\"id\":\"acme\",\"name\":\"Acme\"}"},
                {"/v1/accounts", "application/json", "{\"code\":\"x\",\"type\":\"ASSET\",\"currency\":\"USD\"}"},
                {"/v1/reconciliations", "text/csv", "processor_ref\n"}};
        for (String[] call : calls) {
            mvc.perform(post(call[0]).contentType(call[1]).content(call[2]).header("Idempotency-Key", "k")
                            .header("Authorization", SIGNED_IN))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.code").value("service_unavailable"));
        }
        mvc.perform(get("/v1/payments").accept(MediaType.APPLICATION_JSON)
                .header("Authorization", SIGNED_IN)).andExpect(status().isServiceUnavailable());
        mvc.perform(get("/readyz")).andExpect(status().isServiceUnavailable());
        mvc.perform(get("/healthz")).andExpect(status().isOk());
    }

    @Test
    void theDemoProfileDoesNotSeedIdsOnPostgres() {
        // A second start would begin the same sequence and create a payment id that is stored already.
        assertThat(ids.isSeeded()).isFalse();
    }
}
