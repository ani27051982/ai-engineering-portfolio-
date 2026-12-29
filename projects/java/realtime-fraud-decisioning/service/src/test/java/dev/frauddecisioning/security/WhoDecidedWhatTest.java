package dev.frauddecisioning.security;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.frauddecisioning.support.TestRealm;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

/**
 * A held payment keeps the analyst who decided it, whatever the request says, and only an analyst reads which account
 * paid.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = "fraud.admin.fault-injection-enabled=true")
@AutoConfigureMockMvc
class WhoDecidedWhatTest {

    private static final TestRealm REALM = TestRealm.shared();
    private static final String SWITCH = REALM.system("card-switch", "payment-switch");
    private static final String VERA = REALM.person("vera", "viewer");
    private static final String ANNA = REALM.person("anna", "analyst");
    private static final String ADAM = REALM.person("adam", "admin");

    @DynamicPropertySource
    static void signIn(DynamicPropertyRegistry registry) {
        registry.add("OIDC_ISSUER_URI", REALM::issuer);
        registry.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
    }

    @Autowired
    MockMvc mvc;

    private ResultActions call(String token, HttpMethod method, String path, String body) throws Exception {
        return mvc.perform(request(method, path).header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).content(body));
    }

    /** A payment that the rules hold: large, at night, from a new device. */
    private void hold(String id) throws Exception {
        call(ADAM, HttpMethod.PUT, "/v1/admin/fault-injection", "{\"mode\":\"ERROR\"}").andExpect(status().isOk());
        try {
            call(SWITCH, HttpMethod.POST, "/v1/transactions/score", """
                    {"transactionId":"%s","accountId":"acct-%s","amount":2600.00,"currency":"USD",
                     "merchantCategory":"travel","country":"US","deviceId":"dev-secret",
                     "timestamp":"2026-12-03T10:00:00Z"}""".formatted(id, id))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.decision").value("REVIEW"));
        } finally {
            call(ADAM, HttpMethod.PUT, "/v1/admin/fault-injection", "{\"mode\":\"NONE\"}");
        }
    }

    @Test
    void theAnalystComesFromTheSignInAndNotFromTheRequest() throws Exception {
        hold("who-1");

        call(ANNA, HttpMethod.POST, "/v1/reviews/who-1/resolve",
                "{\"outcome\":\"DECLINE\",\"note\":\"called the holder\",\"resolvedBy\":\"somebody else\"}")
                .andExpect(status().isOk()).andExpect(jsonPath("$.resolvedBy").value("anna"));

        call(ANNA, HttpMethod.GET, "/v1/reviews?status=RESOLVED", "")
                .andExpect(jsonPath("$[?(@.id == 'who-1')].resolvedBy").value(contains("anna")))
                .andExpect(jsonPath("$[?(@.id == 'who-1')].accountId").value(contains("acct-who-1")));
    }

    @Test
    void onlyAnAnalystReadsWhichAccountPaid() throws Exception {
        hold("who-2");
        String events = "/v1/admin/events?limit=1000";
        String payment = "$[?(@.transactionId == 'who-2')].transaction";

        call(ANNA, HttpMethod.GET, events, "").andExpect(jsonPath("$[*].accountId").value(hasItem("acct-who-2")))
                .andExpect(jsonPath(payment + ".deviceId").value(contains("dev-secret")));
        for (String token : new String[] {VERA, ADAM}) {
            call(token, HttpMethod.GET, events, "").andExpect(status().isOk())
                    .andExpect(jsonPath("$[*].accountId").value(everyItem(nullValue())))
                    .andExpect(jsonPath(payment + ".accountId").value(contains(nullValue())))
                    .andExpect(jsonPath(payment + ".deviceId").value(contains(nullValue())))
                    .andExpect(jsonPath(payment + ".amount").value(contains(2600.0)));
        }
    }

    @Test
    void theApiSaysWhoIsSignedIn() throws Exception {
        call(ANNA, HttpMethod.GET, "/v1/me", "").andExpect(jsonPath("$.signIn").value(true))
                .andExpect(jsonPath("$.name").value("anna")).andExpect(jsonPath("$.fullName").value("anna Test"))
                .andExpect(jsonPath("$.roles").value(contains("analyst")));
    }
}
