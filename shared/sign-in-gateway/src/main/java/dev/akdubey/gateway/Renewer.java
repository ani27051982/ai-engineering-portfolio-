// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import dev.akdubey.gateway.Keycloak.SignInEnded;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Gives a token that is good for the next request. A page sends several requests at once, and a refresh token works
 * only once, so exactly one request renews. The others go on with the old token while it lasts, or wait.
 */
@Component
public class Renewer {
    /** Keycloak cannot renew the token now, and the old one has ended. The session itself stays. */
    static class SignInUnavailable extends RuntimeException {
        SignInUnavailable(Throwable cause) {
            super("The sign-in service does not answer", cause);
        }
    }

    private static final Logger LOG = LoggerFactory.getLogger(Renewer.class);
    /** Longer than one renewal can take, so that nobody else starts one meanwhile. */
    private static final Duration LOCK = Keycloak.LONGEST.plusSeconds(4);
    private static final Duration LONGEST_WAIT = LOCK.plusSeconds(1);
    private static final Duration LOOK_AGAIN = Duration.ofMillis(100);
    /** A token that ends sooner could end on its way to the API. */
    private static final Duration ON_ITS_WAY = Duration.ofSeconds(5);
    private final TokenStore store;
    private final Keycloak keycloak;
    private final Settings settings;
    private final MeterRegistry meters;

    public Renewer(TokenStore store, Keycloak keycloak, Settings settings, MeterRegistry meters) {
        this.store = store;
        this.keycloak = keycloak;
        this.settings = settings;
        this.meters = meters;
    }

    /** Fails with SignInEnded when the person must sign in again, and with SignInUnavailable when they must wait. */
    Mono<Tokens> fresh(String handle) {
        return look(handle).timeout(LONGEST_WAIT, Mono.error(() -> new SignInUnavailable(null)));
    }

    private Mono<Tokens> look(String handle) {
        return load(handle).flatMap(tokens -> {
            if (tokens.signedIn().plus(settings.sessionMax()).isBefore(Instant.now())) {
                return store.delete(handle).then(Mono.error(new SignInEnded()));
            }
            if (lasts(tokens, settings.renewEarly())) {
                return Mono.just(tokens);
            }
            return renewOnce(handle).switchIfEmpty(Mono.defer(() -> lasts(tokens, ON_ITS_WAY) ? Mono.just(tokens)
                    : Mono.delay(LOOK_AGAIN).then(Mono.defer(() -> look(handle)))));
        });
    }

    private Mono<Tokens> load(String handle) {
        return store.load(handle).switchIfEmpty(Mono.error(SignInEnded::new));
    }

    private static boolean lasts(Tokens tokens, Duration longer) {
        return tokens.accessEnds().minus(longer).isAfter(Instant.now());
    }

    /**
     * Empty when another request is renewing. It goes on to its end even if the browser hangs up, because Keycloak has
     * made the old refresh token worthless by then.
     */
    private Mono<Tokens> renewOnce(String handle) {
        Mono<Tokens> work = Mono.usingWhen(store.lock(handle, LOCK),
                owner -> load(handle).flatMap(tokens -> lasts(tokens, settings.renewEarly()) ? Mono.just(tokens)
                        : ask(handle, tokens)),
                owner -> store.unlock(handle, owner));
        return Mono.defer(() -> Mono.fromFuture(work.toFuture(), true));
    }

    private Mono<Tokens> ask(String handle, Tokens old) {
        return keycloak.renew(old)
                .flatMap(tokens -> store.save(handle, tokens).thenReturn(tokens))
                .doOnNext(tokens -> count("renewed"))
                .onErrorResume(SignInEnded.class, ended -> {
                    count("ended");
                    return store.delete(handle).then(Mono.error(ended));
                })
                .onErrorResume(error -> !(error instanceof SignInEnded), error -> {
                    count("failed");
                    LOG.warn("No renewal: {}", String.valueOf(error));
                    return lasts(old, ON_ITS_WAY) ? Mono.just(old) : Mono.error(new SignInUnavailable(error));
                });
    }

    private void count(String result) {
        meters.counter("gateway.renewals", "result", result).increment();
    }
}
