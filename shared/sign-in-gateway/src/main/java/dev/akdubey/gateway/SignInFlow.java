// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.security.core.Authentication;
import org.springframework.security.web.server.WebFilterExchange;
import org.springframework.security.web.server.csrf.CsrfToken;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/** The pages around the sign-in: the way to Keycloak and back, and the way out. */
@RestController
public class SignInFlow {
    static final String SIGN_IN = "/auth/sign-in";
    static final String SIGN_OUT = "/auth/sign-out";
    static final String START = "/auth/start";
    static final String RETURN_TO = "returnTo";
    private static final Logger LOG = LoggerFactory.getLogger(SignInFlow.class);
    /** Idle time of a session that has not become a sign-in. */
    private static final Duration UNUSED = Duration.ofMinutes(10);
    /** A path on this site: no scheme, no host, and nothing a browser could take for one. */
    private static final Pattern OWN_PATH = Pattern.compile("/(?!/)(?:[\\w\\-./?=&~+,:]|%[0-9A-Fa-f]{2})*");
    private static final String COMPLETE = "gateway.signed-out-everywhere";
    private final Keycloak keycloak;
    private final TokenStore store;
    private final Duration idle;
    private final MeterRegistry meters;

    public SignInFlow(Keycloak keycloak, TokenStore store, @Value("${spring.session.timeout}") Duration idle,
            MeterRegistry meters) {
        this.keycloak = keycloak;
        this.store = store;
        this.idle = idle;
        this.meters = meters;
    }

    static String ownPath(String wanted) {
        return OWN_PATH.matcher(wanted).matches() ? wanted : "/";
    }

    /** Remembers where the person wanted to go. When Keycloak is down they read that here, not a browser error. */
    @GetMapping(SIGN_IN)
    Mono<Void> signIn(@RequestParam(name = RETURN_TO, defaultValue = "/") String wanted, ServerWebExchange exchange) {
        return keycloak.isUp().flatMap(up -> up ? exchange.getSession().flatMap(session -> {
            session.getAttributes().put(RETURN_TO, ownPath(wanted));
            if (session.getAttribute(SignedIn.HOME) == null) {
                session.setMaxIdleTime(UNUSED);
            }
            return redirect(exchange.getResponse(), START + "/" + Keycloak.REGISTRATION);
        }) : Problems.write(exchange, HttpStatus.SERVICE_UNAVAILABLE,
                "Sign-in is not available right now. Try again shortly."));
    }

    /** For load balancers that ask on the public port. Whether the gateway may get requests is decided on the inside. */
    @GetMapping(value = "/auth/healthz", produces = MediaType.TEXT_PLAIN_VALUE)
    Mono<String> healthz() {
        return Mono.just("ok");
    }

    @GetMapping("/auth/failed")
    Mono<Void> failed(ServerWebExchange exchange) {
        count("failed");
        return Problems.page(exchange, HttpStatus.UNAUTHORIZED, "The sign-in did not finish",
                "<p>It took too long, was cancelled, or was started again in another tab.</p>"
                        + "<p><a href=\"" + SIGN_IN + "\">Sign in again</a></p>");
    }

    /** For pages without a script of their own, such as Streamlit: a button that sends the anti-forgery value. */
    @GetMapping(SIGN_OUT)
    Mono<Void> askToSignOut(ServerWebExchange exchange) {
        Mono<CsrfToken> token = exchange.getRequiredAttribute(CsrfToken.class.getName());
        return token.flatMap(forgery -> Problems.page(exchange, HttpStatus.OK, "Sign out?",
                "<form method=\"post\" action=\"" + SIGN_OUT + "\"><input type=\"hidden\" name=\""
                        + forgery.getParameterName() + "\" value=\"" + forgery.getToken()
                        + "\"><button>Sign out</button></form><p><a href=\"/\">Stay signed in</a></p>"));
    }

    /** The session has a new number now, so a number that somebody planted before the sign-in is worthless. */
    Mono<Void> signedIn(WebFilterExchange filter, Authentication person) {
        ServerWebExchange exchange = filter.getExchange();
        return exchange.getSession().flatMap(session -> {
            session.getAttributes().put(SignedIn.HOME, session.getId());
            session.setMaxIdleTime(idle);
            String wanted = session.getAttributeOrDefault(RETURN_TO, "/");
            session.getAttributes().remove(RETURN_TO);
            count("signed-in");
            LOG.info("Signed in: {}", person.getName());
            return redirect(exchange.getResponse(), wanted);
        });
    }

    /** Ends the tokens, the session here and the session in Keycloak. */
    Mono<Void> end(WebFilterExchange filter, Authentication person) {
        ServerWebExchange exchange = filter.getExchange();
        return exchange.getSession().flatMap(session -> SignedIn.place(session)
                .flatMap(place -> store.load(place).flatMap(tokens -> store.delete(place)
                        .then(keycloak.signOut(tokens))))
                .defaultIfEmpty(true)
                .doOnNext(everywhere -> exchange.getAttributes().put(COMPLETE, everywhere))
                .then(session.invalidate())
                .doOnSuccess(done -> LOG.info("Signed out: {}", person.getName())));
    }

    /** Spring builds this answer before it runs the sign-out above, so the answer looks at the result only when asked. */
    Mono<Void> signedOut(WebFilterExchange filter, Authentication person) {
        return Mono.defer(() -> tell(filter.getExchange()));
    }

    /**
     * A script reads the answer; after a form there is a page. It does not lead on by itself: browsers stop a form
     * whose way ends at another address, such as Keycloak's.
     */
    private Mono<Void> tell(ServerWebExchange exchange) {
        count("signed-out");
        if (exchange.getRequest().getHeaders().getAccept().contains(MediaType.TEXT_HTML)) {
            String elsewhere = Boolean.FALSE.equals(exchange.getAttribute(COMPLETE))
                    ? "<p>The sign-in page could not be told. On a shared computer, close the browser too.</p>" : "";
            return Problems.page(exchange, HttpStatus.OK, "You are signed out",
                    elsewhere + "<p><a href=\"" + SIGN_IN + "\">Sign in again</a></p>");
        }
        ServerHttpResponse response = exchange.getResponse();
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] body = ("{\"signedOutEverywhere\":" + exchange.getAttribute(COMPLETE) + "}")
                .getBytes(StandardCharsets.UTF_8);
        return response.writeWith(Mono.fromSupplier(() -> response.bufferFactory().wrap(body)));
    }

    private static Mono<Void> redirect(ServerHttpResponse response, String path) {
        response.setStatusCode(HttpStatus.SEE_OTHER);
        response.getHeaders().setLocation(URI.create(path));
        return response.setComplete();
    }

    private void count(String result) {
        meters.counter("gateway.sign.ins", "result", result).increment();
    }
}
