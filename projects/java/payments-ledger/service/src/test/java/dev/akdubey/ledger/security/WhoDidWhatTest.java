package dev.akdubey.ledger.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.akdubey.ledger.support.TestRealm;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * With sign-in on: every payment step and settlement file keeps who did it, and for a merchant's own system the
 * payments of another merchant do not exist, not even with a repeated Idempotency-Key.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest
@AutoConfigureMockMvc
class WhoDidWhatTest {

    private static final TestRealm REALM = TestRealm.shared();

    @DynamicPropertySource
    static void signIn(DynamicPropertyRegistry registry) {
        registry.add("OIDC_ISSUER_URI", REALM::issuer);
        registry.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
    }

    @Autowired
    MockMvc mvc;

    private final String run = UUID.randomUUID().toString().substring(0, 8);
    private final String books = "books-" + run;
    private final String cycles = "cycles-" + run;
    private final String omar = REALM.person("omar", "payments-operator");
    private final String fiona = REALM.person("fiona", "finance");
    private final String ava = REALM.person("ava", "auditor");

    @BeforeEach
    void merchants() throws Exception {
        for (String id : new String[] {books, cycles}) {
            send(REALM.person("adam", "admin"), "/v1/merchants", key(), "{\"id\":\"" + id + "\",\"name\":\"" + id
                    + "\"}").andExpect(status().isCreated());
        }
    }

    private static String key() {
        return UUID.randomUUID().toString();
    }

    private ResultActions send(String token, String path, String key, String body) throws Exception {
        return mvc.perform(post(path).header("Authorization", "Bearer " + token).header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON).content(body));
    }

    private ResultActions read(String token, String path) throws Exception {
        return mvc.perform(get(path).header("Authorization", "Bearer " + token));
    }

    private static JsonNode json(ResultActions result) throws Exception {
        return JsonMapper.shared().readTree(result.andReturn().getResponse().getContentAsString());
    }

    private static String payment(String merchant) {
        return "{\"merchant_id\":\"" + merchant + "\",\"amount\":1000,\"currency\":\"USD\"}";
    }

    @Test
    void everyStepKeepsWhoDidIt() throws Exception {
        JsonNode paid = json(send(REALM.merchant(books), "/v1/payments", key(), payment(books)));
        String path = "/v1/payments/" + paid.get("id").asString();
        send(omar, path + "/capture", key(), "{}").andExpect(status().isOk());
        String csv = "processor_ref,payment_id,amount,currency,status,settled_at\n" + paid.get("processor_ref").asString()
                + "," + paid.get("id").asString() + ",1000,USD,SETTLED,2026-12-29\n";
        mvc.perform(post("/v1/reconciliations").header("Authorization", "Bearer " + fiona)
                .header("Idempotency-Key", key()).contentType("text/csv").content(csv)).andExpect(status().isCreated());
        send(fiona, path + "/refunds", key(), "{\"amount\":100}").andExpect(status().isCreated());

        read(ava, path).andExpect(jsonPath("$.history", hasSize(5)))
                .andExpect(jsonPath("$.history[0].by").value(books)).andExpect(jsonPath("$.history[1].by").value(books))
                .andExpect(jsonPath("$.history[2].by").value("omar"))
                .andExpect(jsonPath("$.history[3].by").value("fiona"))
                .andExpect(jsonPath("$.history[3].to_state").value("SETTLED"))
                .andExpect(jsonPath("$.history[4].by").value("fiona"));
        read(ava, "/v1/reconciliations?limit=1").andExpect(jsonPath("$.items[0].by").value("fiona"));
        // The merchant sees its payment, but not the names of the people who work on it.
        read(REALM.merchant(books), path).andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("PARTIALLY_REFUNDED"))
                .andExpect(jsonPath("$.history[2].by").doesNotExist());
    }

    @Test
    void anotherMerchantsPaymentDoesNotExist() throws Exception {
        String key = key();
        JsonNode theirs = json(send(REALM.merchant(books), "/v1/payments", key, payment(books)));
        String id = theirs.get("id").asString();
        String other = REALM.merchant(cycles);

        String unknown = json(read(other, "/v1/payments/pay_unknown")).get("detail").asString();
        for (String step : new String[] {"/capture", "/void", "/refunds"}) {
            send(other, "/v1/payments/" + id + step, key(), "{\"amount\":1}").andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.detail").value(unknown.replace("pay_unknown", id)));
        }
        read(other, "/v1/payments/" + id).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.detail").value(unknown.replace("pay_unknown", id)));
        read(other, "/v1/payments").andExpect(jsonPath("$.count").value(0));
        read(other, "/v1/payments?merchant_id=" + books).andExpect(jsonPath("$.count").value(0));
        read(other, "/v1/payments?merchant_id=" + cycles).andExpect(jsonPath("$.count").value(0));
        read(REALM.merchant(books), "/v1/payments").andExpect(jsonPath("$.items[0].id").value(id));
        read(ava, "/v1/payments?merchant_id=" + books).andExpect(jsonPath("$.count").value(1));

        // The same request with the same key: its owner gets the stored answer, another merchant gets nothing.
        send(REALM.merchant(books), "/v1/payments", key, payment(books)).andExpect(status().isCreated())
                .andExpect(header().string("Idempotent-Replayed", "true"));
        JsonNode refused = json(send(other, "/v1/payments", key, payment(books)).andExpect(status().isNotFound())
                .andExpect(header().doesNotExist("Idempotent-Replayed")));
        assertThat(refused.get("detail").asString()).isEqualTo("merchant " + books + " does not exist");
        assertThat(refused.toString()).doesNotContain(id);
        // And the same key for its own payment starts a payment of its own.
        assertThat(json(send(other, "/v1/payments", key, payment(cycles)).andExpect(status().isCreated())).get("id")
                .asString()).isNotEqualTo(id);
    }

    @Test
    void aMerchantsTokenThatNamesNoMerchantSeesNothing() throws Exception {
        send(REALM.merchant(books), "/v1/payments", key(), payment(books)).andExpect(status().isCreated());
        String lost = REALM.person("lost", "merchant");

        read(lost, "/v1/payments").andExpect(status().isOk()).andExpect(jsonPath("$.count").value(0));
        send(lost, "/v1/payments", key(), payment(books)).andExpect(status().isNotFound());
    }

    /** The role is checked before the key, so a stored answer never reaches somebody who may not have it. */
    @Test
    void aStoredAnswerNeedsTheRoleToo() throws Exception {
        String key = key();
        send(omar, "/v1/payments", key, payment(books)).andExpect(status().isCreated());

        send(ava, "/v1/payments", key, payment(books)).andExpect(status().isForbidden())
                .andExpect(header().doesNotExist("Idempotent-Replayed"));
    }

    @Test
    void tellsWhoIsSignedIn() throws Exception {
        read(REALM.person("sam", "payments-operator", "finance"), "/v1/me").andExpect(status().isOk())
                .andExpect(jsonPath("$.sign_in").value(true)).andExpect(jsonPath("$.name").value("sam"))
                .andExpect(jsonPath("$.full_name").value("sam Test"))
                .andExpect(jsonPath("$.roles[0]").value("finance")).andExpect(jsonPath("$.roles", hasSize(2)));
        read(REALM.merchant(books), "/v1/me").andExpect(jsonPath("$.merchant_id").value(books));
    }
}
