package dev.akdubey.ledger.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.akdubey.ledger.support.TestRealm;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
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
 * project. The table is the one that the Python ledger holds too, and a route that is missing in it stops the start.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest
@AutoConfigureMockMvc
class PermissionTableTest {

    private static final TestRealm REALM = TestRealm.shared();
    private static final Permissions TABLE =
            Permissions.parse(JsonMapper.shared().readTree(Path.of("../permissions.json")));
    private static final List<String> ROLES =
            List.of("auditor", "payments-operator", "finance", "admin", "merchant");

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
        var call = request(HttpMethod.valueOf(rule.method()), rule.path().getPatternString().replace("{id}", "nothing")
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
                assertThat(status).as(route + " for " + role).isIn(200, 400, 404);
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
            bad.add(REALM.token(c -> c.subject("1").claim("preferred_username", "ava").claim("roles", ROLES)
                    .expirationTime(Date.from(Instant.now().minusSeconds(60)))));
            bad.add(REALM.token(c -> c.subject("1").claim("preferred_username", "ava").claim("roles", ROLES)
                    .audience("order-saga-api")));
        }
        for (String token : bad) {
            assertThat(answer(rule, token)).as(route + " with " + token)
                    .isIn(rule.open() ? List.of(200, 404) : List.of(401));
        }
    }

    @Test
    void aRefusalIsAProblemThatSaysWhatIsMissing() throws Exception {
        mvc.perform(request(HttpMethod.GET, "/v1/payments")).andExpect(status().isUnauthorized())
                .andExpect(content().contentType("application/problem+json"))
                .andExpect(header().string("WWW-Authenticate", "Bearer")).andExpect(header().exists("X-Request-Id"))
                .andExpect(jsonPath("$.code").value("unauthenticated"))
                .andExpect(jsonPath("$.detail").value("sign in first"));
        mvc.perform(request(HttpMethod.GET, "/v1/payments").header("Authorization", "Bearer stale"))
                .andExpect(jsonPath("$.detail").value("the sign-in has ended or is not valid; sign in again"));
        mvc.perform(request(HttpMethod.POST, "/v1/payments/pay_1/refunds")
                        .header("Authorization", "Bearer " + REALM.person("omar", "payments-operator")))
                .andExpect(status().isForbidden()).andExpect(jsonPath("$.code").value("forbidden"))
                .andExpect(jsonPath("$.detail").value("this needs one of these roles: finance, merchant"));
    }

    @Test
    void aRouteOutsideTheTableDoesNotExist() throws Exception {
        String token = REALM.person("adam", ROLES.toArray(String[]::new));
        for (String path : List.of("/v1/secret", "/v1/payments/", "/v1/payments/a/b/c", "/error")) {
            mvc.perform(request(HttpMethod.GET, path).header("Authorization", "Bearer " + token))
                    .andExpect(status().isNotFound()).andExpect(jsonPath("$.code").value("not_found"));
        }
        mvc.perform(request(HttpMethod.DELETE, "/v1/payments").header("Authorization", "Bearer " + token))
                .andExpect(status().isNotFound());
        mvc.perform(request(HttpMethod.HEAD, "/v1/stats").header("Authorization", "Bearer "
                + REALM.person("shop", "merchant"))).andExpect(status().isForbidden());
    }

    @Test
    void aRouteThatIsMissingInTheTableStopsTheStart() {
        assertThatCode(() -> SecurityConfig.requireInTable(RequestMappingInfo.paths("/v1/payments/{other}")
                .methods(RequestMethod.GET).build(), TABLE)).doesNotThrowAnyException();
        for (RequestMappingInfo route : List.of(
                RequestMappingInfo.paths("/v1/payments/{id}/history").methods(RequestMethod.GET).build(),
                RequestMappingInfo.paths("/v1/payments").methods(RequestMethod.GET, RequestMethod.PUT).build(),
                RequestMappingInfo.paths("/v1/payments").build())) {
            assertThatThrownBy(() -> SecurityConfig.requireInTable(route, TABLE))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("permissions.json");
        }
    }

    @Test
    void aBrokenTableStopsTheStart() {
        String table = "{\"roles\":{\"auditor\":\"\"},\"routes\":[{\"route\":\"GET /x\",\"allow\":%s}]}";
        for (String allow : List.of("[\"auditr\"]", "\"everyone\"", "{}")) {
            assertThatThrownBy(() -> Permissions.parse(JsonMapper.shared().readTree(table.formatted(allow))))
                    .as(allow).isInstanceOf(RuntimeException.class);
        }
        assertThat(Permissions.parse(JsonMapper.shared().readTree(table.formatted("[\"auditor\"]"))).rules()).hasSize(1);
    }

    /** A copy of this project alone has no Python ledger beside it. */
    @Test
    void thePythonLedgerHoldsTheSameTable() throws Exception {
        Path other = Path.of("../../../python/payments-ledger/permissions.json");
        Assumptions.assumeTrue(Files.exists(other));

        assertThat(Files.readString(other)).isEqualTo(Files.readString(Path.of("../permissions.json")));
    }
}
