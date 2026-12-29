package dev.frauddecisioning.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.frauddecisioning.support.TestRealm;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpMethod;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import tools.jackson.databind.json.JsonMapper;

/**
 * Every route is tried with every role, with no sign-in, with a token that has ended and with a token for another
 * project. A route that is missing in the table stops the start.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = "fraud.admin.fault-injection-enabled=true")
@AutoConfigureMockMvc
class PermissionTableTest {

    private static final TestRealm REALM = TestRealm.shared();
    private static final Permissions TABLE =
            Permissions.parse(JsonMapper.shared().readTree(Path.of("src/main/resources/permissions.json")));
    private static final List<String> ROLES =
            List.of("viewer", "analyst", "admin", "payment-switch");

    @DynamicPropertySource
    static void signIn(DynamicPropertyRegistry registry) {
        registry.add("OIDC_ISSUER_URI", REALM::issuer);
        registry.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
    }

    @Autowired
    MockMvc mvc;

    static Stream<String> routes() {
        return TABLE.rules().stream().map(Permissions.Rule::route);
    }

    private static Permissions.Rule rule(String route) {
        return TABLE.rules().stream().filter(r -> r.route().equals(route)).findFirst().orElseThrow();
    }

    /** Sends an empty request, so whoever is let in gets a 200, a 400 or a 404. */
    private int answer(Permissions.Rule rule, String token) throws Exception {
        var call = request(HttpMethod.valueOf(rule.method()), rule.path().getPatternString().replaceAll("\\{[^/]*}", "nothing")
                .replace("**", "nothing"));
        if (token != null) {
            call.header("Authorization", "Bearer " + token);
        }
        return mvc.perform(call).andReturn().getResponse().getStatus();
    }

    @ParameterizedTest
    @MethodSource("routes")
    void letsInTheRolesOfTheTableAndNobodyElse(String route) throws Exception {
        Permissions.Rule rule = rule(route);
        for (String role : ROLES) {
            int status = answer(rule, REALM.person("tester", role));
            if (rule.open() || rule.roles().isEmpty() || rule.roles().contains(role)) {
                assertThat(status).as(route + " for " + role).isIn(200, 400, 404, 415);
            } else {
                assertThat(status).as(route + " for " + role).isEqualTo(403);
            }
        }
        assertThat(answer(rule, REALM.person("newcomer"))).as(route + " without a role")
                .isIn(rule.roles().isEmpty() ? List.of(200, 404) : List.of(403));
    }

    @ParameterizedTest
    @MethodSource("routes")
    void aRouteBehindSignInNeedsAGoodToken(String route) throws Exception {
        Permissions.Rule rule = rule(route);
        List<String> bad = new ArrayList<>();
        bad.add(null);
        if (!rule.open()) { // a probe sends no token at all
            bad.add("not-a-token");
            bad.add(REALM.token(c -> c.subject("1").claim("preferred_username", "vera").claim("roles", ROLES)
                    .expirationTime(Date.from(Instant.now().minusSeconds(60)))));
            bad.add(REALM.token(c -> c.subject("1").claim("preferred_username", "vera").claim("roles", ROLES)
                    .audience("payments-ledger-java-api")));
        }
        for (String token : bad) {
            assertThat(answer(rule, token)).as(route + " with " + token)
                    .isIn(rule.open() ? List.of(200, 404) : List.of(401));
        }
    }

    @Test
    void aRefusalIsAProblemThatSaysWhatIsMissing() throws Exception {
        mvc.perform(request(HttpMethod.GET, "/v1/stats")).andExpect(status().isUnauthorized())
                .andExpect(content().contentType("application/problem+json"))
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.title").value("Unauthorized"))
                .andExpect(jsonPath("$.detail").value("sign in first"));
        mvc.perform(request(HttpMethod.GET, "/v1/stats").header("Authorization", "Bearer stale"))
                .andExpect(jsonPath("$.detail").value("the sign-in has ended or is not valid; sign in again"));
        mvc.perform(request(HttpMethod.POST, "/v1/reviews/tx-1/resolve")
                        .header("Authorization", "Bearer " + REALM.person("adam", "admin")))
                .andExpect(status().isForbidden()).andExpect(jsonPath("$.title").value("Forbidden"))
                .andExpect(jsonPath("$.detail").value("this needs one of these roles: analyst"));
    }

    @Test
    void thePaymentSwitchCanScoreAndNothingElse() {
        assertThat(TABLE.rules().stream().filter(r -> r.roles().contains("payment-switch"))
                .map(Permissions.Rule::route)).containsExactly("POST /v1/transactions/score");
    }

    @Test
    void aRouteOutsideTheTableDoesNotExist() throws Exception {
        String token = REALM.person("adam", ROLES.toArray(String[]::new));
        for (String path : List.of("/v1/secret", "/v1/reviews/", "/v1/reviews/a/b/c", "/error")) {
            mvc.perform(request(HttpMethod.GET, path).header("Authorization", "Bearer " + token))
                    .andExpect(status().isNotFound()).andExpect(jsonPath("$.title").value("Not Found"));
        }
        mvc.perform(request(HttpMethod.DELETE, "/v1/reviews").header("Authorization", "Bearer " + token))
                .andExpect(status().isNotFound());
        mvc.perform(request(HttpMethod.HEAD, "/v1/stats").header("Authorization", "Bearer "
                + REALM.system("card-switch", "payment-switch"))).andExpect(status().isForbidden());
    }

    @Test
    void aRouteThatIsMissingInTheTableStopsTheStart() {
        assertThatCode(() -> SecurityConfig.requireInTable(RequestMappingInfo.paths("/v1/cases/{other}")
                .methods(RequestMethod.GET).build(), TABLE)).doesNotThrowAnyException();
        for (RequestMappingInfo route : List.of(
                RequestMappingInfo.paths("/v1/reviews/{id}/history").methods(RequestMethod.GET).build(),
                RequestMappingInfo.paths("/v1/reviews").methods(RequestMethod.GET, RequestMethod.PUT).build(),
                RequestMappingInfo.paths("/v1/reviews").build())) {
            assertThatThrownBy(() -> SecurityConfig.requireInTable(route, TABLE))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("permissions.json");
        }
    }

    @Test
    void aBrokenTableStopsTheStart() {
        String table = "{\"roles\":{\"viewer\":\"\"},\"routes\":[{\"route\":\"GET /x\",\"allow\":%s}]}";
        for (String allow : List.of("[\"viewr\"]", "\"everyone\"", "{}")) {
            assertThatThrownBy(() -> Permissions.parse(JsonMapper.shared().readTree(table.formatted(allow))))
                    .as(allow).isInstanceOf(RuntimeException.class);
        }
        assertThat(Permissions.parse(JsonMapper.shared().readTree(table.formatted("[\"viewer\"]"))).rules()).hasSize(1);
    }
}
