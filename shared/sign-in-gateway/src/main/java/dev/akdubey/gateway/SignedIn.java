// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.HexFormat;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClient;
import org.springframework.security.oauth2.client.web.server.ServerOAuth2AuthorizedClientRepository;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebSession;
import reactor.core.publisher.Mono;

/** Puts the tokens of a new sign-in into the token store. The session gets only the name of their place. */
@Component
public class SignedIn implements ServerOAuth2AuthorizedClientRepository {
    /** The session attribute with the place of the tokens. */
    static final String PLACE = "tokens";
    /** The session attribute with the session's own number, so that a copy of it is worthless. */
    static final String HOME = "home";
    private static final int PLACE_BYTES = 32;
    private final SecureRandom random = new SecureRandom();
    private final TokenStore store;

    public SignedIn(TokenStore store) {
        this.store = store;
    }

    /** Empty when nobody is signed in with this session, or when it is a copy of somebody's session. */
    static Mono<String> place(WebSession session) {
        return session.getId().equals(session.getAttribute(HOME)) ? Mono.justOrEmpty(session.<String>getAttribute(PLACE))
                : Mono.empty();
    }

    /** Spring calls this right after Keycloak gave the tokens, before the session gets its new number. */
    @Override
    public Mono<Void> saveAuthorizedClient(OAuth2AuthorizedClient client, Authentication person,
            ServerWebExchange exchange) {
        byte[] bytes = new byte[PLACE_BYTES];
        random.nextBytes(bytes);
        String place = HexFormat.of().formatHex(bytes);
        var tokens = new Tokens(client.getAccessToken().getTokenValue(), client.getAccessToken().getExpiresAt(),
                client.getRefreshToken().getTokenValue(), Instant.now());
        return exchange.getSession().flatMap(session -> {
            session.getAttributes().put(PLACE, place);
            return store.save(place, tokens);
        });
    }

    /** Nobody asks for it this way: SessionTokens reads the store itself. */
    @Override
    public <T extends OAuth2AuthorizedClient> Mono<T> loadAuthorizedClient(String registration, Authentication person,
            ServerWebExchange exchange) {
        return Mono.empty();
    }

    @Override
    public Mono<Void> removeAuthorizedClient(String registration, Authentication person, ServerWebExchange exchange) {
        return exchange.getSession().flatMap(session -> place(session).flatMap(store::delete));
    }
}
