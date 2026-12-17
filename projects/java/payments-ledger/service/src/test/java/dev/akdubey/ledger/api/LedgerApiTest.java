package dev.akdubey.ledger.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.outbox.OutboxRelay;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

/**
 * The HTTP API in its offline mode (in-memory store, local relay): status codes, problem documents, idempotency
 * headers, reconciliation uploads in both content types, statements, health and metrics.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest
@AutoConfigureMockMvc
@AutoConfigureObservability(tracing = false)
class LedgerApiTest {

    @Autowired
    MockMvc mvc;
    @Autowired
    ObjectMapper mapper;
    @Autowired
    OutboxRelay relay;

    static String key() {
        return UUID.randomUUID().toString();
    }

    ResultActions postJson(String path, String key, String body) throws Exception {
        var req = post(path).contentType(MediaType.APPLICATION_JSON).content(body);
        if (key != null) {
            req.header("Idempotency-Key", key);
        }
        return mvc.perform(req);
    }

    JsonNode json(ResultActions r) throws Exception {
        return mapper.readTree(r.andReturn().getResponse().getContentAsString());
    }

    String merchant() throws Exception {
        String id = "m-" + UUID.randomUUID().toString().substring(0, 8);
        postJson("/v1/merchants", key(), "{\"id\":\"" + id + "\",\"name\":\"Test Shop\"}")
                .andExpect(status().isCreated()).andExpect(jsonPath("$.fee_bps").value(290));
        return id;
    }

    @Test
    void createReplayAndConflictingReuseOfAKey() throws Exception {
        String m = merchant();
        String k = key();
        String body = "{\"merchant_id\":\"" + m + "\",\"amount\":4200,\"currency\":\"EUR\",\"customer_ref\":\"c1\"}";
        String first = postJson("/v1/payments", k, body).andExpect(status().isCreated())
                .andExpect(header().doesNotExist("Idempotent-Replayed"))
                .andExpect(jsonPath("$.state").value("AUTHORIZED")).andReturn().getResponse().getContentAsString();
        String reordered = "{\"currency\":\"EUR\",\"customer_ref\":\"c1\",\"amount\":4200,\"merchant_id\":\"" + m + "\"}";
        postJson("/v1/payments", k, reordered).andExpect(status().isCreated())
                .andExpect(header().string("Idempotent-Replayed", "true")).andExpect(content().string(first));
        postJson("/v1/payments", k, body.replace("4200", "4201"))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.code").value("idempotency_key_reused"))
                .andExpect(jsonPath("$.type").value("urn:payments-ledger:problem:idempotency_key_reused"));
        mvc.perform(get("/v1/payments").param("merchant_id", m)).andExpect(jsonPath("$.count").value(1));
    }

    @Test
    void missingOrInvalidKeysAndMalformedBodiesAre400() throws Exception {
        postJson("/v1/payments", null, "{}").andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("missing_idempotency_key"));
        postJson("/v1/payments", "x".repeat(256), "{}").andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("validation_error"));
        postJson("/v1/payments", key(), "{not json").andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("validation_error"));
        postJson("/v1/payments", key(), "{\"merchant_id\":\"nobody\",\"amount\":1,\"currency\":\"USD\"}")
                .andExpect(status().isNotFound()).andExpect(jsonPath("$.code").value("not_found"));
    }

    @Test
    void fullLifecycleWithHistoryPostingsAndIllegalTransition() throws Exception {
        String m = merchant();
        JsonNode p = json(postJson("/v1/payments", key(), "{\"merchant_id\":\"" + m
                + "\",\"amount\":10000,\"currency\":\"USD\"}").andExpect(status().isCreated()));
        String id = p.get("id").asText();
        postJson("/v1/payments/" + id + "/capture", key(), "{\"amount\":9000}").andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("CAPTURED")).andExpect(jsonPath("$.fee_amount").value(291));
        postJson("/v1/payments/" + id + "/refunds", key(), "{\"amount\":1000,\"reason\":\"size\"}")
                .andExpect(status().isCreated()).andExpect(jsonPath("$.state").value("PARTIALLY_REFUNDED"))
                .andExpect(jsonPath("$.refundable_amount").value(8000));
        String voidKey = key();
        postJson("/v1/payments/" + id + "/void", voidKey, "").andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("illegal_transition"))
                .andExpect(jsonPath("$.from_state").value("PARTIALLY_REFUNDED"))
                .andExpect(jsonPath("$.to_state").value("VOIDED"));
        // The 409 is stored under its key: a retry gets the same answer, marked as a replay.
        postJson("/v1/payments/" + id + "/void", voidKey, "").andExpect(status().isConflict())
                .andExpect(header().string("Idempotent-Replayed", "true"));

        JsonNode detail = json(mvc.perform(get("/v1/payments/" + id)).andExpect(status().isOk()));
        assertThat(detail.get("history")).hasSize(4);
        assertThat(detail.get("ledger_transaction_ids")).hasSize(3);
        String capture = detail.get("ledger_transaction_ids").get(1).asText();
        mvc.perform(get("/v1/ledger/transactions/" + capture)).andExpect(status().isOk())
                .andExpect(jsonPath("$.type").value("CAPTURE")).andExpect(jsonPath("$.postings", hasSize(5)))
                .andExpect(jsonPath("$.postings[0].account_code").value("auth:holds"));
        mvc.perform(get("/v1/payments").param("state", "partially_refunded").param("merchant_id", m))
                .andExpect(jsonPath("$.items[0].id").value(id));
        mvc.perform(get("/v1/ledger/trial-balance")).andExpect(jsonPath("$.balanced").value(true));
    }

    @Test
    void accountsBalancesAndPostings() throws Exception {
        String code = "expense:test-" + UUID.randomUUID().toString().substring(0, 6);
        JsonNode a = json(postJson("/v1/accounts", key(), "{\"code\":\"" + code + "\",\"type\":\"EXPENSE\","
                + "\"currency\":\"GBP\"}").andExpect(status().isCreated()));
        String id = a.get("id").asText();
        assertThat(a.get("normal_side").asText()).isEqualTo("DEBIT");
        postJson("/v1/accounts", key(), "{\"code\":\"" + code + "\",\"type\":\"EXPENSE\",\"currency\":\"GBP\"}")
                .andExpect(status().isConflict()).andExpect(jsonPath("$.code").value("already_exists"));
        postJson("/v1/accounts", key(), "{\"code\":\"x\",\"type\":\"STOCK\",\"currency\":\"GBP\"}")
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value("validation_error"));
        mvc.perform(get("/v1/accounts/" + id + "/balance")).andExpect(jsonPath("$.balance").value(0));
        mvc.perform(get("/v1/accounts/" + id + "/postings").param("limit", "5"))
                .andExpect(jsonPath("$.postings", hasSize(0)));
        mvc.perform(get("/v1/accounts/acc_nope")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("not_found"));
        mvc.perform(get("/v1/accounts/balances")).andExpect(status().isOk());
    }

    @Test
    void reconciliationAsCsvAndMultipartIsIdempotentByFile() throws Exception {
        String m = merchant();
        JsonNode p = json(postJson("/v1/payments", key(), "{\"merchant_id\":\"" + m
                + "\",\"amount\":777,\"currency\":\"INR\",\"capture\":true}"));
        String csv = "processor_ref,payment_id,amount,currency,status,settled_at\n" + p.get("processor_ref").asText()
                + "," + p.get("id").asText() + ",777,INR,SETTLED,2026-12-02\n";
        JsonNode report = json(mvc.perform(post("/v1/reconciliations").contentType("text/csv").content(csv)
                .header("Idempotency-Key", key()).header("X-File-Name", "inr.csv")).andExpect(status().isCreated()));
        assertThat(report.at("/summary/matched").asInt()).isEqualTo(1);
        assertThat(report.get("file_name").asText()).isEqualTo("inr.csv");
        // Same file again, new key, as multipart: the stored report, 200, nothing re-applied.
        mvc.perform(multipart("/v1/reconciliations").file(new MockMultipartFile("file", "again.csv", "text/csv",
                        csv.getBytes())).header("Idempotency-Key", key()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.id").value(report.get("id").asText()))
                .andExpect(jsonPath("$.summary.matched").value(1));
        mvc.perform(get("/v1/reconciliations/" + report.get("id").asText())).andExpect(status().isOk())
                .andExpect(jsonPath("$.rows[0].outcome").value("matched"));
        mvc.perform(post("/v1/reconciliations").contentType("text/csv").content("garbage\n")
                        .header("Idempotency-Key", key())).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("invalid_settlement_file")).andExpect(jsonPath("$.line").value(1));
        mvc.perform(get("/v1/payments/" + p.get("id").asText())).andExpect(jsonPath("$.state").value("SETTLED"));
    }

    @Test
    void statementsAreBuiltByTheLocalRelay() throws Exception {
        String m = merchant();
        postJson("/v1/payments", key(), "{\"merchant_id\":\"" + m + "\",\"amount\":1500,\"currency\":\"USD\","
                + "\"capture\":true}").andExpect(status().isCreated());
        relay.drainOnce();
        mvc.perform(get("/v1/merchants/" + m + "/statements")).andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].captured_amount").value(1500))
                .andExpect(jsonPath("$.items[0].fee_amount").value(74));
        mvc.perform(get("/v1/stats")).andExpect(status().isOk())
                .andExpect(jsonPath("$.backends.postgres").value(false))
                .andExpect(jsonPath("$.trial_balance_balanced").value(true));
    }

    @Test
    void probesMetricsAndRequestIds() throws Exception {
        mvc.perform(get("/healthz")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("UP"));
        mvc.perform(get("/readyz")).andExpect(status().isOk());
        postJson("/v1/merchants", key(), "{\"id\":\"Bad Id\",\"name\":\"x\"}").andExpect(status().isBadRequest());
        mvc.perform(get("/metrics")).andExpect(status().isOk())
                .andExpect(content().string(containsString("http_server_requests_seconds_count")))
                .andExpect(content().string(containsString("ledger_transactions_stored")));
        mvc.perform(get("/v1/ledger/trial-balance").header("X-Request-Id", "req-123"))
                .andExpect(header().string("X-Request-Id", "req-123"));
        mvc.perform(get("/v1/nothing-here")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("not_found"));
    }
}
