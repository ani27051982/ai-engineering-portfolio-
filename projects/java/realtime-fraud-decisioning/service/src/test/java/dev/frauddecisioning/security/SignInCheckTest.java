package dev.frauddecisioning.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jwt.JWTClaimsSet;
import dev.frauddecisioning.config.FraudProperties;
import dev.frauddecisioning.support.TestRealm;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.oauth2.jwt.BadJwtException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Tests for the token check itself: whose tokens are taken, and what happens while Keycloak is away or has changed
 * its key.
 *
 * @author Animesh Kumar Dubey
 */
class SignInCheckTest {

    private final TestRealm realm = new TestRealm();

    private SignInCheck check(Duration keysKept) {
        return new SignInCheck(new FraudProperties.SignIn(realm.issuer(), TestRealm.AUDIENCE, ""), keysKept);
    }

    private static Consumer<JWTClaimsSet.Builder> vera(Consumer<JWTClaimsSet.Builder> change) {
        return c -> {
            c.subject("1").claim("preferred_username", "vera");
            change.accept(c);
        };
    }

    @Test
    void readsTheCallerFromTheToken() {
        SignInCheck check = check(Duration.ofMinutes(10));

        Actor person = (Actor) SignedIn.from(check.decode(realm.person("anna", "analyst", "admin"))).getPrincipal();
        assertThat(person.id()).isEqualTo("id-of-anna");
        assertThat(person.fullName()).isEqualTo("anna Test");
        assertThat(person.roles()).containsExactlyInAnyOrder("analyst", "admin");
        assertThat(person.maySeeAccounts()).isTrue();

        SignedIn system = SignedIn.from(check.decode(realm.system("card-switch", "payment-switch")));
        Actor cardSwitch = (Actor) system.getPrincipal();
        assertThat(cardSwitch.name()).isEqualTo("card-switch");
        assertThat(cardSwitch.fullName()).isEqualTo("card-switch");
        assertThat(cardSwitch.maySeeAccounts()).isFalse();
        assertThat(system.getCredentials()).isEqualTo("");
    }

    @Test
    void refusesEveryTokenThatIsNotForThisApi() {
        SignInCheck check = check(Duration.ofMinutes(10));
        try (TestRealm stranger = new TestRealm()) {
            List<String> refused = List.of(
                    realm.token(vera(c -> c.expirationTime(Date.from(Instant.now().minusSeconds(10))))),
                    realm.token(vera(c -> c.expirationTime(null))),
                    realm.token(vera(c -> c.audience("order-saga-api"))),
                    realm.token(vera(c -> c.audience((String) null))),
                    realm.token(vera(c -> c.issuer("https://elsewhere.example"))),
                    realm.token(vera(c -> c.subject(null))),
                    realm.token(vera(c -> c.claim("preferred_username", " "))),
                    // The right names in it, but signed by somebody else.
                    stranger.token(vera(c -> c.issuer(realm.issuer()))),
                    "not-a-token");
            for (String token : refused) {
                assertThatThrownBy(() -> check.decode(token)).isInstanceOf(BadJwtException.class);
            }
        }
        assertThat(check.decode(realm.token(vera(c -> {
        }))).getSubject()).isEqualTo("1");
    }

    @Test
    void theLastKeysGoOnWorkingWhileKeycloakIsAway() throws Exception {
        SignInCheck check = check(Duration.ofMillis(50));
        check.decode(realm.person("anna", "analyst"));

        realm.away(true);
        Thread.sleep(80); // the keys are due to be read again
        assertThat(check.decode(realm.person("vera", "viewer")).getSubject()).isEqualTo("id-of-vera");
        assertThat(realm.asked()).isGreaterThan(1);
    }

    @Test
    void aTokenIsCheckedOnceAndStillEndsOnTime() throws Exception {
        SignInCheck check = check(Duration.ofMinutes(10));
        // Clocks may differ by five seconds, so this one has one or two seconds left.
        String token = realm.token(vera(c -> c
                .issueTime(Date.from(Instant.now().minusSeconds(60)))
                .expirationTime(Date.from(Instant.now().minusSeconds(3)))));

        assertThat(check.decode(token)).isSameAs(check.decode(token));

        Thread.sleep(2_100);
        assertThatThrownBy(() -> check.decode(token)).isInstanceOf(BadJwtException.class);
    }

    @Test
    void aNewKeyIsFetchedWhenATokenNamesIt() {
        SignInCheck check = check(Duration.ofMinutes(10));
        check.decode(realm.person("vera", "viewer"));

        realm.changeKey("second");

        assertThat(check.decode(realm.person("vera", "viewer")).getSubject()).isEqualTo("id-of-vera");
    }

    @Test
    void inventedKeyNamesDoNotMakeItAskKeycloakEachTime() {
        SignInCheck check = check(Duration.ofMinutes(10));
        try (TestRealm stranger = new TestRealm()) {
            for (int i = 0; i < 20; i++) {
                stranger.changeKey("invented-" + i);
                String token = stranger.token(vera(c -> c.issuer(realm.issuer())));
                assertThatThrownBy(() -> check.decode(token)).isInstanceOf(BadJwtException.class);
            }
        }
        assertThat(realm.asked()).isLessThanOrEqualTo(3);
    }

    @Test
    void withoutAnyKeyItSaysThatSignInIsUnavailable() {
        realm.away(true);
        SignInCheck check = check(Duration.ofMinutes(10));

        assertThatThrownBy(() -> check.decode(realm.person("vera", "viewer")))
                .isInstanceOf(SignInCheck.Unavailable.class);
    }

    @Test
    void theAddressOfTheKeysCanBeAnother() {
        assertThat(new FraudProperties.SignIn("https://id.example/realms/x", "a", "").keysUrl())
                .hasToString("https://id.example/realms/x/protocol/openid-connect/certs");
        assertThat(new FraudProperties.SignIn("https://id.example/realms/x", "a", "http://keycloak/certs").keysUrl())
                .hasToString("http://keycloak/certs");
        assertThatThrownBy(() -> new FraudProperties.SignIn("https://id.example", "a", "nowhere:/x").keysUrl())
                .hasMessageContaining("OIDC_JWKS_URI");
    }

    @Test
    void whileSignInIsUnavailableTheAnswerSaysWhenToTryAgain() throws Exception {
        var refusals = new SecurityConfig.Refusals(Permissions.load(), JsonMapper.shared());
        var response = new MockHttpServletResponse();

        refusals.notSignedIn(new MockHttpServletRequest("GET", "/v1/stats"), response,
                new SignInCheck.Unavailable(new IllegalStateException()));

        assertThat(response.getStatus()).isEqualTo(503);
        assertThat(response.getHeader("Retry-After")).isEqualTo("10");
        assertThat(response.getContentAsString()).contains("Service Unavailable", "try again shortly");
    }
}
