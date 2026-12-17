package dev.frauddecisioning.api;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasItem;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

/**
 * Integration tests for scoring: idempotent repeats, reviews, blocked
 * countries, fallback and validation.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = "fraud.admin.fault-injection-enabled=true")
@AutoConfigureMockMvc
class ScoringApiIntegrationTest {

    @Autowired
    private MockMvc mvc;

    @AfterEach
    void resetFaults() throws Exception {
        mvc.perform(put("/v1/admin/fault-injection").contentType(MediaType.APPLICATION_JSON)
                .content("{\"mode\":\"NONE\"}"));
    }

    private ResultActions score(String id, String account, String amount, String category, String country,
                                String device, String timestamp) throws Exception {
        String body = """
                {"transactionId":"%s","accountId":"%s","amount":%s,"currency":"USD",
                 "merchantCategory":"%s","country":"%s","deviceId":"%s","timestamp":"%s"}
                """.formatted(id, account, amount, category, country, device, timestamp);
        return mvc.perform(post("/v1/transactions/score").contentType(MediaType.APPLICATION_JSON).content(body));
    }

    @Test
    void scoresAnOrdinaryTransactionAndServesRepeatsFromTheIdempotencyStore() throws Exception {
        score("it-1", "it-acct-1", "42.50", "grocery", "US", "dev-a", "2026-12-01T14:05:00Z")
                .andExpect(status().isOk())
                .andExpect(header().string(TransactionController.IDEMPOTENT_REPLAY_HEADER, "false"))
                .andExpect(jsonPath("$.transactionId").value("it-1"))
                .andExpect(jsonPath("$.decision").value("APPROVE"))
                .andExpect(jsonPath("$.score").isNumber())
                .andExpect(jsonPath("$.modelVersion").value("fraud-lr-1.0.0"))
                .andExpect(jsonPath("$.fallbackUsed").value(false))
                .andExpect(jsonPath("$.latencyMs").isNumber());

        score("it-1", "it-acct-1", "42.50", "grocery", "US", "dev-a", "2026-12-01T14:05:00Z")
                .andExpect(status().isOk())
                .andExpect(header().string(TransactionController.IDEMPOTENT_REPLAY_HEADER, "true"))
                .andExpect(jsonPath("$.decision").value("APPROVE"));
    }

    @Test
    void riskyContextGoesToReviewAndCanBeResolved() throws Exception {
        score("it-2a", "it-acct-2", "42.50", "grocery", "US", "dev-a", "2026-12-01T14:05:00Z")
                .andExpect(jsonPath("$.decision").value("APPROVE"));
        score("it-2b", "it-acct-2", "899.00", "electronics", "GB", "dev-b", "2026-12-02T02:10:00Z")
                .andExpect(jsonPath("$.decision").value("REVIEW"))
                .andExpect(jsonPath("$.reasons", hasItem("NEW_DEVICE")));

        mvc.perform(get("/v1/reviews").param("status", "PENDING"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", hasItem("it-2b")));

        mvc.perform(post("/v1/reviews/it-2b/resolve").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"outcome\":\"DECLINE\",\"note\":\"cardholder confirmed not theirs\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("RESOLVED"))
                .andExpect(jsonPath("$.outcome").value("DECLINE"));

        mvc.perform(post("/v1/reviews/it-2b/resolve").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"outcome\":\"APPROVE\"}"))
                .andExpect(status().isConflict());
        mvc.perform(post("/v1/reviews/nope/resolve").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"outcome\":\"APPROVE\"}"))
                .andExpect(status().isNotFound());
    }

    @Test
    void blockedCountryIsDeclined() throws Exception {
        score("it-3", "it-acct-3", "15.00", "grocery", "KP", "dev-a", "2026-12-01T14:05:00Z")
                .andExpect(jsonPath("$.decision").value("DECLINE"))
                .andExpect(jsonPath("$.reasons", hasItem("BLOCKED_COUNTRY")));
    }

    @Test
    void injectedModelFailureUsesRulesOnlyFallback() throws Exception {
        mvc.perform(put("/v1/admin/fault-injection").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"mode\":\"ERROR\"}"))
                .andExpect(jsonPath("$.mode").value("ERROR"));

        score("it-4", "it-acct-4", "25.00", "grocery", "US", "dev-a", "2026-12-01T14:05:00Z")
                .andExpect(jsonPath("$.fallbackUsed").value(true))
                .andExpect(jsonPath("$.score").doesNotExist())
                .andExpect(jsonPath("$.reasons", contains("MODEL_ERROR")))
                .andExpect(jsonPath("$.decision").value("APPROVE"));
    }

    @Test
    void invalidRequestsAreRejectedWithFieldErrors() throws Exception {
        score("it-5", "it-acct-5", "-3", "grocery", "USA", "dev-a", "2026-12-01T14:05:00Z")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[*].field", hasItem("amount")))
                .andExpect(jsonPath("$.errors[*].field", hasItem("country")));
    }

    @Test
    void replayStatsAndHealthEndpointsRespond() throws Exception {
        score("it-6", "it-acct-6", "12.00", "fuel", "US", "dev-a", "2026-12-01T14:05:00Z");

        mvc.perform(post("/v1/admin/replay"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventsReplayed").isNumber());
        mvc.perform(get("/v1/admin/features/it-acct-6"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transactionsRetained").value(1));
        mvc.perform(get("/v1/admin/features/unknown-account")).andExpect(status().isNotFound());
        mvc.perform(get("/v1/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total").isNumber())
                .andExpect(jsonPath("$.latencyMs.p95").isNumber());
        mvc.perform(get("/actuator/health")).andExpect(jsonPath("$.status").value("UP"));
    }
}
