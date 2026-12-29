package dev.frauddecisioning.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.frauddecisioning.FraudDecisioningApplication;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;

/**
 * Tests for the caller of a request, and that a service on a real database does not start without sign-in.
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
        assertThat(Actor.known(List.of("analyst", "second-step", "analyst"))).containsExactly("analyst");
        assertThat(Actor.known(List.of("payment-switch"))).containsExactly("payment-switch");
        assertThat(Actor.known(null)).isEmpty();
    }

    @Test
    void aRealDatabaseNeedsSignIn() {
        assertThatThrownBy(() -> new SpringApplicationBuilder(FraudDecisioningApplication.class).profiles("postgres")
                .run("--spring.datasource.url=jdbc:postgresql://localhost:1/none", "--spring.flyway.enabled=false",
                        "--spring.datasource.hikari.initialization-fail-timeout=-1", "--server.port=0"))
                .hasStackTraceContaining("sign-in must be on: set OIDC_ISSUER_URI and OIDC_AUDIENCE");
    }
}
