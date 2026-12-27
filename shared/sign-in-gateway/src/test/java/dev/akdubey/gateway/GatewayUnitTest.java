// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.gateway.Keycloak.SignInEnded;
import dev.akdubey.gateway.Renewer.SignInUnavailable;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.tracing.Tracer;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;
import org.springframework.boot.SpringApplication;
import org.springframework.cloud.gateway.filter.ratelimit.RateLimiter;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.support.ConfigurationService;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.mock.web.server.MockWebSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class GatewayUnitTest {
    private static final String KEY = Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes());
    private static final String NEXT_KEY = Base64.getEncoder().encodeToString("fedcba9876543210fedcba9876543210"
            .getBytes());

    private static Settings settings(String url, String secret, String file, String... keys) {
        URI issuer = URI.create("http://localhost:1/realms/p");
        return new Settings(URI.create(url), issuer, issuer, "gateway", secret, file, List.of(keys),
                Duration.ofHours(10), Duration.ofSeconds(60), false);
    }

    @Test
    void unsafeSettingsStopTheStart() {
        assertThat(settings("http://localhost:8080", "s", "", Settings.LOCAL_KEY).secure()).isFalse();
        assertThat(settings("https://pay.example:8443", "", "/token", KEY).origin()).isEqualTo("https://pay.example:8443");
        assertThatThrownBy(() -> settings("http://pay.example", "s", "", KEY)).hasMessageContaining("https");
        assertThatThrownBy(() -> settings("http:/nothing", "s", "", KEY)).hasMessageContaining("https");
        assertThatThrownBy(() -> settings("https://pay.example", "", "", KEY)).hasMessageContaining("Set either");
        assertThatThrownBy(() -> settings("https://pay.example", "s", "/token", KEY)).hasMessageContaining("Set either");
        assertThatThrownBy(() -> settings("https://pay.example", "s", "")).hasMessageContaining("SESSION_KEYS is missing");
        assertThatThrownBy(() -> settings("https://pay.example", "s", "", "c2hvcnQ=")).hasMessageContaining("32 bytes");
        assertThatThrownBy(() -> settings("https://pay.example", "s", "", Settings.LOCAL_KEY))
                .hasMessageContaining("public");
    }

    @Test
    void overHttpsTheCookieBelongsToThisHostAlone() {
        Settings settings = settings("https://pay.example", "s", "", KEY);
        var exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/"));
        new SessionConfig().webSessionIdResolver(settings, new Sealer(settings)).setSessionId(exchange, "7");
        assertThat(exchange.getResponse().getCookies().getFirst("__Host-session").toString())
                .contains("Secure", "Path=/", "SameSite=Lax").doesNotContain("Domain");
        StepVerifier.create(new IdentityFilter(Mockito.mock(Tracer.class), settings).filter(exchange, next -> Mono.empty()))
                .verifyComplete();
        assertThat(exchange.getResponse().getHeaders().getFirst("Strict-Transport-Security")).contains("max-age");
    }

    @Test
    void aSealOpensOnlyWithOurKeyAndAtItsOwnPlace() {
        Sealer old = new Sealer(settings("https://pay.example", "s", "", KEY));
        Sealer both = new Sealer(settings("https://pay.example", "s", "", NEXT_KEY, KEY));
        Sealer next = new Sealer(settings("https://pay.example", "s", "", NEXT_KEY));
        byte[] sealed = old.seal("token".getBytes(), "place");
        assertThat(both.open(sealed, "place")).as("while the key changes").contains("token".getBytes());
        assertThat(next.open(sealed, "place")).as("after the change").isEmpty();
        assertThat(old.open(sealed, "another place")).isEmpty();
        assertThat(old.open(new byte[3], "place")).isEmpty();
        sealed[sealed.length - 1] ^= 1;
        assertThat(old.open(sealed, "place")).isEmpty();
        assertThat(both.verified(old.sign("7"))).contains("7");
        assertThat(next.verified(old.sign("7"))).isEmpty();
        assertThat(next.verified("7")).isEmpty();
        var serializer = new SessionConfig().springSessionDefaultRedisSerializer(old);
        assertThat(serializer.deserialize(null)).isNull();
        assertThat(serializer.deserialize(new byte[40])).as("counts as missing").isNull();
        assertThat(serializer.deserialize(serializer.serialize("value"))).isEqualTo("value");
    }

    @Test
    void theProofOfThisGatewayIsReadFromItsFile(@TempDir Path folder) throws Exception {
        Path file = folder.resolve("token");
        StubKeycloak stub = new StubKeycloak();
        URI issuer = URI.create(stub.issuer());
        var settings = new Settings(URI.create("https://pay.example"), issuer, issuer, "gateway", "", file.toString(),
                List.of(KEY), Duration.ofHours(10), Duration.ofSeconds(60), false);
        Keycloak keycloak = new Keycloak(settings, CircuitBreakerRegistry.ofDefaults());
        Tokens tokens = new Tokens("a", Instant.now(), "vera~1", Instant.now());
        StepVerifier.create(keycloak.renew(tokens)).verifyError(UncheckedIOException.class);
        Files.writeString(file, "signed-by-kubernetes\n");
        StepVerifier.create(keycloak.renew(tokens)).verifyError(SignInEnded.class);
        assertThat(stub.forms.getLast()).containsEntry("client_assertion", "signed-by-kubernetes")
                .containsEntry("client_id", "gateway").doesNotContainKey("client_secret")
                .containsEntry("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer");
        StepVerifier.create(keycloak.signOut(tokens)).expectNext(true).verifyComplete();
    }

    @Test
    void aRenewalThatNeverEndsIsNotWaitedForForEver() {
        TokenStore store = Mockito.mock(TokenStore.class);
        Tokens ended = new Tokens("a", Instant.now().minusSeconds(1), "r", Instant.now());
        Mockito.when(store.load("place")).thenReturn(Mono.just(ended));
        Mockito.when(store.lock(Mockito.eq("place"), Mockito.any())).thenReturn(Mono.empty());
        Renewer renewer = new Renewer(store, null, settings("https://pay.example", "s", "", KEY),
                new SimpleMeterRegistry());
        StepVerifier.withVirtualTime(() -> renewer.fresh("place")).thenAwait(Duration.ofSeconds(20))
                .verifyError(SignInUnavailable.class);
    }

    /** Between the look and the lock another replica can finish a renewal. */
    @Test
    void whoeverGetsTheLockLooksAgainBeforeRenewing() {
        TokenStore store = Mockito.mock(TokenStore.class);
        Instant now = Instant.now();
        Tokens fresh = new Tokens("new", now.plusSeconds(300), "r2", now);
        Mockito.when(store.load("place")).thenReturn(Mono.just(new Tokens("old", now, "r1", now)), Mono.just(fresh));
        Mockito.when(store.lock(Mockito.eq("place"), Mockito.any())).thenReturn(Mono.just("me"));
        Mockito.when(store.unlock("place", "me")).thenReturn(Mono.empty());
        Renewer renewer = new Renewer(store, null, settings("https://pay.example", "s", "", KEY),
                new SimpleMeterRegistry());
        StepVerifier.create(renewer.fresh("place")).expectNext(fresh).verifyComplete();
        Mockito.verify(store).unlock("place", "me");
        assertThatThrownBy(() -> Tokens.parse("not tokens")).hasMessageContaining("Not a set of tokens");
    }

    @Test
    void onlyAFailingRedisIsExplained() {
        Unavailable handler = new Unavailable();
        var exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/"));
        StepVerifier.create(handler.handle(exchange, new DataBufferLimitException("x")))
                .verifyError(DataBufferLimitException.class);
        StepVerifier.create(handler.handle(exchange, new QueryTimeoutException("x"))).verifyComplete();
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        StepVerifier.create(handler.handle(exchange, new QueryTimeoutException("x")))
                .verifyError(QueryTimeoutException.class);
    }

    @Test
    void springFindsNoTokensInTheSessionAndCanForgetThem() {
        TokenStore store = Mockito.mock(TokenStore.class);
        Mockito.when(store.delete("place")).thenReturn(Mono.empty());
        SignedIn signedIn = new SignedIn(store);
        var session = new MockWebSession();
        var exchange = MockServerWebExchange.builder(MockServerHttpRequest.get("/")).session(session).build();
        StepVerifier.create(signedIn.loadAuthorizedClient("keycloak", null, exchange)).verifyComplete();
        StepVerifier.create(signedIn.removeAuthorizedClient("keycloak", null, exchange)).verifyComplete();
        Mockito.verifyNoInteractions(store);
        session.getAttributes().put(SignedIn.HOME, session.getId());
        session.getAttributes().put(SignedIn.PLACE, "place");
        StepVerifier.create(signedIn.removeAuthorizedClient("keycloak", null, exchange)).verifyComplete();
        Mockito.verify(store).delete("place");
    }

    @Test
    void headersThatNameACallerAreKnown() {
        for (String name : List.of("X-User-Id", "x-forwarded-user", "X-Serverless-Authorization", "X-Merchant-Id")) {
            assertThat(IdentityFilter.claimsIdentity(name)).as(name).isTrue();
        }
        assertThat(IdentityFilter.claimsIdentity("X-XSRF-TOKEN")).isFalse();
    }

    @Test
    void withoutATraceTheRequestStillPasses() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/health"));
        Settings settings = settings("http://localhost:8080", "s", "", KEY);
        StepVerifier.create(new IdentityFilter(Tracer.NOOP, settings).filter(exchange, next -> Mono.empty()))
                .verifyComplete();
        IdentityFilter untraced = new IdentityFilter(Mockito.mock(Tracer.class), settings);
        StepVerifier.create(untraced.filter(exchange, next -> Mono.empty())).verifyComplete();
        assertThat(untraced.getOrder()).isNegative();
    }

    @Test
    void addressesHaveANameForTheLimiter() {
        assertThat(RateLimitConfig.addressOf(null)).isEqualTo("unknown");
        assertThat(RateLimitConfig.addressOf(new InetSocketAddress("10.0.0.1", 1))).isEqualTo("10.0.0.1");
    }

    /** The client of Redis can lose both the answer and the time-out when they come at the same moment. */
    @Test
    void anAnswerOfRedisThatNeverComesDoesNotHoldTheRequest() {
        ReactiveStringRedisTemplate silent = Mockito.mock(ReactiveStringRedisTemplate.class, call -> Flux.never());
        var context = new GenericApplicationContext();
        context.registerBean(ReactiveStringRedisTemplate.class, () -> silent);
        context.registerBean(RedisRateLimiter.REDIS_SCRIPT_NAME, RedisScript.class,
                () -> RedisScript.of("return {1, 1}", List.class));
        context.registerBean(ConfigurationService.class, () -> new ConfigurationService(null, () -> null, () -> null));
        context.refresh();
        TimedRateLimiter limiter = new TimedRateLimiter(1, 1);
        limiter.setApplicationContext(context);
        StepVerifier.create(limiter.isAllowed("address", "address-10.0.0.1"))
                .expectNextMatches(RateLimiter.Response::isAllowed).expectComplete().verify(Duration.ofSeconds(5));
    }

    @Test
    void startsWithSpring() {
        try (var spring = Mockito.mockStatic(SpringApplication.class)) {
            GatewayApplication.main(new String[] {"--x"});
            spring.verify(() -> SpringApplication.run(GatewayApplication.class, "--x"));
        }
        assertThat(new GatewayApplication()).isNotNull();
    }
}
