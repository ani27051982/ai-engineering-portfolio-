package dev.akdubey.ledger.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.LedgerApplication;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;

/**
 * Tests for the caller of a request, and that a ledger on a real database does not start without sign-in.
 *
 * @author Animesh Kumar Dubey
 */
class ActorTest {

    @Test
    void codeThatNoRequestReachedHasNoActor() {
        SecurityContextHolder.clearContext();
        assertThatThrownBy(Actor::current).isInstanceOf(IllegalStateException.class);
        try {
            SecurityContextHolder.getContext().setAuthentication(
                    new UsernamePasswordAuthenticationToken("somebody", ""));
            assertThatThrownBy(Actor::current).isInstanceOf(IllegalStateException.class);
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    @Test
    void keepsOnlyTheRolesOfThisProject() {
        assertThat(Actor.known(List.of("finance", "second-step", "finance"))).containsExactly("finance");
        assertThat(Actor.known(List.of("merchant"))).containsExactly("merchant");
        assertThat(Actor.known(null)).isEmpty();
    }

    @Test
    void aRealDatabaseNeedsSignIn() {
        assertThatThrownBy(() -> new SpringApplicationBuilder(LedgerApplication.class).profiles("postgres")
                .run("--spring.datasource.url=jdbc:postgresql://localhost:1/none", "--spring.flyway.enabled=false",
                        "--spring.datasource.hikari.initialization-fail-timeout=-1", "--server.port=0"))
                .hasStackTraceContaining("sign-in must be on: set OIDC_ISSUER_URI and OIDC_AUDIENCE");
        assertThat(Actor.LOCAL.isMerchantOnly()).isFalse();
    }
}
