// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import dev.akdubey.gateway.Keycloak.SignInEnded;
import dev.akdubey.gateway.Renewer.SignInUnavailable;
import java.util.function.Consumer;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebSession;
import reactor.core.publisher.Mono;

/** Turns the browser's session into the person's token on the way to the API. The cookie stays here. */
@Component
public class SessionTokens implements GlobalFilter, Ordered {
    static final String SCREENS = "screens";
    private final Renewer renewer;
    private final Settings settings;

    public SessionTokens(Renewer renewer, Settings settings) {
        this.renewer = renewer;
        this.settings = settings;
    }

    /** Before the filters of the route, so that a retry does not ask for a token again. */
    @Override
    public int getOrder() {
        return 0;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        Route route = exchange.getRequiredAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        if (route.getId().equals(SCREENS)) {
            return chain.filter(with(exchange, headers -> {
                headers.remove(HttpHeaders.AUTHORIZATION);
                if (!settings.screensNeedSession()) {
                    headers.remove(HttpHeaders.COOKIE);
                }
            }));
        }
        return exchange.getPrincipal().flatMap(caller -> caller instanceof JwtAuthenticationToken
                ? Mono.just(with(exchange, headers -> headers.remove(HttpHeaders.COOKIE))) : forPerson(exchange))
                .flatMap(chain::filter)
                .onErrorResume(SignInEnded.class, ended -> exchange.getSession().flatMap(WebSession::invalidate)
                        .then(Problems.write(exchange, HttpStatus.UNAUTHORIZED,
                                "Your sign-in has ended. Sign in again.")))
                .onErrorResume(SignInUnavailable.class, down -> Problems.write(exchange,
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "Sign-in is not available right now. You stay signed in. Try again shortly."));
    }

    private Mono<ServerWebExchange> forPerson(ServerWebExchange exchange) {
        return exchange.getSession().flatMap(SignedIn::place).switchIfEmpty(Mono.error(SignInEnded::new))
                .flatMap(renewer::fresh).map(tokens -> with(exchange, headers -> {
                    headers.setBearerAuth(tokens.access());
                    headers.remove(HttpHeaders.COOKIE);
                }));
    }

    private static ServerWebExchange with(ServerWebExchange exchange, Consumer<HttpHeaders> change) {
        return exchange.mutate().request(exchange.getRequest().mutate().headers(change).build()).build();
    }
}
