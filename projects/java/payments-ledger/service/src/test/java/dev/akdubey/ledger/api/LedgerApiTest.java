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

import dev.akdubey.ledger.outbox.OutboxRelay;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The HTTP API in its offline mode (in-memory store, local relay): status codes, problem documents, idempotency
 * headers, reconciliation uploads in both content types, statements, health and metrics.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest
@AutoConfigureMockMvc
@AutoConfigureMetrics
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
        return mapper.readTree(r.andReturn().getResponse().getContentAsByteArray());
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
        String id = p.get("id").asString();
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
        String capture = detail.get("ledger_transaction_ids").get(1).asString();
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
        String id = a.get("id").asString();
        assertThat(a.get("normal_side").asString()).isEqualTo("DEBIT");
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
        String csv = "processor_ref,payment_id,amount,currency,status,settled_at\n" + p.get("processor_ref").asString()
                + "," + p.get("id").asString() + ",777,INR,SETTLED,2026-12-02\n";
        JsonNode report = json(mvc.perform(post("/v1/reconciliations").contentType("text/csv").content(csv)
                .header("Idempotency-Key", key()).header("X-File-Name", "inr.csv")).andExpect(status().isCreated()));
        assertThat(report.at("/summary/matched").asInt()).isEqualTo(1);
        assertThat(report.get("file_name").asString()).isEqualTo("inr.csv");
        // Same file again, new key, as multipart: the stored report, 200, nothing re-applied.
        mvc.perform(multipart("/v1/reconciliations").file(new MockMultipartFile("file", "again.csv", "text/csv",
                        csv.getBytes())).header("Idempotency-Key", key()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.id").value(report.get("id").asString()))
                .andExpect(jsonPath("$.summary.matched").value(1));
        mvc.perform(get("/v1/reconciliations/" + report.get("id").asString())).andExpect(status().isOk())
                .andExpect(jsonPath("$.rows[0].outcome").value("matched"));
        mvc.perform(post("/v1/reconciliations").contentType("text/csv").content("garbage\n")
                        .header("Idempotency-Key", key())).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("invalid_settlement_file")).andExpect(jsonPath("$.line").value(1));
        mvc.perform(get("/v1/payments/" + p.get("id").asString())).andExpect(jsonPath("$.state").value("SETTLED"));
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

    private void assertRefused(String path, String body, String detail) throws Exception {
        postJson(path, key(), body).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("validation_error"))
                .andExpect(jsonPath("$.detail").value(containsString(detail)));
    }

    @Test
    void valuesOfAnotherTypeAreRefusedNotConverted() throws Exception {
        String m = merchant();
        String payment = "{\"merchant_id\":\"" + m + "\",\"amount\":%s,\"currency\":\"USD\"%s}";
        for (String amount : new String[] {"99.99", "1.9e1", "\"250\"", "\"\"", "true"}) {
            assertRefused("/v1/payments", payment.formatted(amount, ""), "amount");
        }
        assertRefused("/v1/payments", payment.formatted("100", ",\"capture\":\"true\""), "capture");
        assertRefused("/v1/payments", payment.formatted("100", ",\"capture\":1"), "capture");
        assertRefused("/v1/payments", payment.formatted("100", ",\"customer_ref\":5"), "customer_ref");
        mvc.perform(get("/v1/payments").param("merchant_id", m)).andExpect(jsonPath("$.count").value(0));

        String id = json(postJson("/v1/payments", key(), payment.formatted("1000", ""))).get("id").asString();
        assertRefused("/v1/payments/" + id + "/capture", "{\"amount\":\"\"}", "amount");
        mvc.perform(get("/v1/payments/" + id)).andExpect(jsonPath("$.state").value("AUTHORIZED"));
        postJson("/v1/payments/" + id + "/capture", key(), "{\"amount\":null}").andExpect(status().isOk());
        assertRefused("/v1/payments/" + id + "/refunds", "{\"amount\":1.5}", "amount");
        mvc.perform(get("/v1/payments/" + id)).andExpect(jsonPath("$.refunded_amount").value(0));
    }

    @Test
    void inputThatCanNeverSucceedIsA400() throws Exception {
        String m = merchant();
        assertRefused("/v1/payments", "null", "must be a JSON object");
        assertRefused("/v1/payments", "{\"amount\":1,\"currency\":\"USD\"}", "merchant_id is required");
        String payment = "{\"merchant_id\":\"%s\",\"amount\":1,\"currency\":\"USD\"%s}";
        assertRefused("/v1/payments", payment.formatted("x".repeat(5000), ""), "merchant_id must be at most 63");
        // Ids no merchant can have are refused before they become the scope of a key, so nothing is stored for them.
        for (String id : new String[] {"acme:order", "_platform", "a\\u0000b", "Bad Id"}) {
            String k = key();
            postJson("/v1/payments", k, payment.formatted(id, "")).andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.code").value("not_found"));
            postJson("/v1/payments", k, payment.formatted(id, "")).andExpect(status().isNotFound())
                    .andExpect(header().doesNotExist("Idempotent-Replayed"));
        }
        assertRefused("/v1/payments", payment.formatted(m, ",\"customer_ref\":\"a\\u0000b\""), "customer_ref");
        assertRefused("/v1/payments", payment.formatted(m, ",\"description\":\"a\\u0000b\""), "description");
        assertRefused("/v1/payments/" + json(postJson("/v1/payments", key(), payment.formatted(m, ""))).get("id")
                .asString() + "/refunds", "{\"amount\":1,\"reason\":\"\\u0000\"}", "reason");
        assertRefused("/v1/merchants", "{\"id\":\"nul-shop\",\"name\":\"a\\u0000b\"}", "name");
        assertRefused("/v1/accounts", "{\"code\":\"a\\u0000b\",\"type\":\"ASSET\",\"currency\":\"USD\"}", "code");
        mvc.perform(get("/v1/payments").param("merchant_id", "a\0b")).andExpect(status().isBadRequest());
        mvc.perform(get("/v1/merchants").accept(MediaType.TEXT_HTML)).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("validation_error"));
    }

    @Test
    void merchantAccountCodesAreReserved() throws Exception {
        String m = "m-" + UUID.randomUUID().toString().substring(0, 8);
        assertRefused("/v1/accounts", "{\"code\":\"merchant:" + m + "\",\"type\":\"ASSET\",\"currency\":\"USD\"}",
                "reserved for merchant accounts");
    }

    @Test
    void settlementFileNamesArriveAsTheyWere() throws Exception {
        String[][] names = {{"2026%E2%80%9312.csv", "2026\u201312.csv"}, {"100%.csv", "100%.csv"},
                {"a+b.csv", "a+b.csv"}, {"a%00%0Ab.csv", "ab.csv"}};
        for (String[] name : names) {
            String csv = "processor_ref,payment_id,amount,currency,status,settled_at\n,pay_" + key()
                    + ",1,USD,SETTLED,2026-12-02\n";
            JsonNode report = json(mvc.perform(post("/v1/reconciliations").contentType("text/csv").content(csv)
                    .header("Idempotency-Key", key()).header("X-File-Name", name[0])).andExpect(status().isCreated()));
            assertThat(report.get("file_name").asString()).isEqualTo(name[1]);
        }
    }

    @Test
    void withoutSignInEverybodyIsTheLocalUser() throws Exception {
        mvc.perform(get("/v1/me")).andExpect(status().isOk()).andExpect(jsonPath("$.sign_in").value(false))
                .andExpect(jsonPath("$.name").value("local")).andExpect(jsonPath("$.roles.length()").value(4));
        String m = merchant();
        String id = json(postJson("/v1/payments", key(), "{\"merchant_id\":\"" + m + "\",\"amount\":5,\"currency\":\"USD\"}"))
                .get("id").asString();
        mvc.perform(get("/v1/payments/" + id)).andExpect(jsonPath("$.history[1].by").value("local"));
    }
}
