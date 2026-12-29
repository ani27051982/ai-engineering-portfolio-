package dev.akdubey.ledger.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jwt.JWTClaimsSet;
import dev.akdubey.ledger.config.Json;
import dev.akdubey.ledger.config.LedgerProperties;
import dev.akdubey.ledger.error.Problems;
import dev.akdubey.ledger.support.TestRealm;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.oauth2.jwt.BadJwtException;

/**
 * Tests for the token check itself: whose tokens are taken, and what happens while Keycloak is away or has changed
 * its key.
 *
 * @author Animesh Kumar Dubey
 */
class SignInCheckTest {

    private final TestRealm realm = new TestRealm();

    private SignInCheck check(Duration keysKept) {
        return new SignInCheck(new LedgerProperties.SignIn(realm.issuer(), TestRealm.AUDIENCE, ""), keysKept);
    }

    private static Consumer<JWTClaimsSet.Builder> ava(Consumer<JWTClaimsSet.Builder> change) {
        return c -> {
            c.subject("1").claim("preferred_username", "ava");
            change.accept(c);
        };
    }

    @Test
    void readsTheCallerFromTheToken() {
        SignInCheck check = check(Duration.ofMinutes(10));

        Actor person = (Actor) SignedIn.from(check.decode(realm.person("fiona", "finance", "auditor"))).getPrincipal();
        assertThat(person.id()).isEqualTo("id-of-fiona");
        assertThat(person.fullName()).isEqualTo("fiona Test");
        assertThat(person.roles()).containsExactlyInAnyOrder("finance", "auditor");
        assertThat(person.mayKnow("any-shop")).isTrue();

        SignedIn system = SignedIn.from(check.decode(realm.merchant("juniper-tea")));
        Actor merchant = (Actor) system.getPrincipal();
        assertThat(merchant.name()).isEqualTo("juniper-tea");
        assertThat(merchant.fullName()).isEqualTo("juniper-tea");
        assertThat(merchant.mayKnow("juniper-tea")).isTrue();
        assertThat(merchant.mayKnow("cobalt-cycles")).isFalse();
        assertThat(system.getCredentials()).isEqualTo("");
    }

    @Test
    void aMerchantsTokenWithoutItsMerchantKnowsNothing() {
        Actor lost = new Actor("1", "shop", "shop", java.util.Set.of("merchant"), null);

        assertThat(lost.mayKnow("juniper-tea")).isFalse();
        assertThat(lost.mayKnow(null)).isFalse();
    }

    @Test
    void refusesEveryTokenThatIsNotForThisApi() {
        SignInCheck check = check(Duration.ofMinutes(10));
        try (TestRealm stranger = new TestRealm()) {
            List<String> refused = List.of(
                    realm.token(ava(c -> c.expirationTime(Date.from(Instant.now().minusSeconds(10))))),
                    realm.token(ava(c -> c.expirationTime(null))),
                    realm.token(ava(c -> c.audience("order-saga-api"))),
                    realm.token(ava(c -> c.audience((String) null))),
                    realm.token(ava(c -> c.issuer("https://elsewhere.example"))),
                    realm.token(ava(c -> c.subject(null))),
                    realm.token(ava(c -> c.claim("preferred_username", " "))),
                    // The right names in it, but signed by somebody else.
                    stranger.token(ava(c -> c.issuer(realm.issuer()))),
                    "not-a-token");
            for (String token : refused) {
                assertThatThrownBy(() -> check.decode(token)).isInstanceOf(BadJwtException.class);
            }
        }
        assertThat(check.decode(realm.token(ava(c -> {
        }))).getSubject()).isEqualTo("1");
    }

    @Test
    void theLastKeysGoOnWorkingWhileKeycloakIsAway() throws Exception {
        SignInCheck check = check(Duration.ofMillis(50));
        String token = realm.person("ava", "auditor");
        check.decode(token);

        realm.away(true);
        Thread.sleep(80); // the keys are due to be read again
        assertThat(check.decode(token).getSubject()).isEqualTo("id-of-ava");
        assertThat(realm.asked()).isGreaterThan(1);
    }

    @Test
    void aNewKeyIsFetchedWhenATokenNamesIt() {
        SignInCheck check = check(Duration.ofMinutes(10));
        check.decode(realm.person("ava", "auditor"));

        realm.changeKey("second");

        assertThat(check.decode(realm.person("ava", "auditor")).getSubject()).isEqualTo("id-of-ava");
    }

    @Test
    void inventedKeyNamesDoNotMakeItAskKeycloakEachTime() {
        SignInCheck check = check(Duration.ofMinutes(10));
        try (TestRealm stranger = new TestRealm()) {
            for (int i = 0; i < 20; i++) {
                stranger.changeKey("invented-" + i);
                String token = stranger.token(ava(c -> c.issuer(realm.issuer())));
                assertThatThrownBy(() -> check.decode(token)).isInstanceOf(BadJwtException.class);
            }
        }
        assertThat(realm.asked()).isLessThanOrEqualTo(3);
    }

    @Test
    void withoutAnyKeyItSaysThatSignInIsUnavailable() {
        realm.away(true);
        SignInCheck check = check(Duration.ofMinutes(10));

        assertThatThrownBy(() -> check.decode(realm.person("ava", "auditor")))
                .isInstanceOf(SignInCheck.Unavailable.class);
    }

    @Test
    void theAddressOfTheKeysCanBeAnother() {
        assertThat(new LedgerProperties.SignIn("https://id.example/realms/x", "a", "").keysUrl())
                .hasToString("https://id.example/realms/x/protocol/openid-connect/certs");
        assertThat(new LedgerProperties.SignIn("https://id.example/realms/x", "a", "http://keycloak/certs").keysUrl())
                .hasToString("http://keycloak/certs");
        assertThatThrownBy(() -> new LedgerProperties.SignIn("https://id.example", "a", "nowhere:/x").keysUrl())
                .hasMessageContaining("OIDC_JWKS_URI");
    }

    @Test
    void whileSignInIsUnavailableTheAnswerSaysWhenToTryAgain() throws Exception {
        var refusals = new SecurityConfig.Refusals(Permissions.load(), new Problems(Json.newMapper()));
        var response = new MockHttpServletResponse();

        refusals.notSignedIn(new MockHttpServletRequest("GET", "/v1/payments"), response,
                new SignInCheck.Unavailable(new IllegalStateException()));

        assertThat(response.getStatus()).isEqualTo(503);
        assertThat(response.getHeader("Retry-After")).isEqualTo("10");
        assertThat(response.getContentAsString()).contains("sign_in_unavailable", "try again shortly");
    }
}
