package dev.akdubey.ledger.security;

import java.util.List;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;

/**
 * Spring Security's view of a caller whose token has been checked. The token itself is not kept.
 *
 * @author Animesh Kumar Dubey
 */
public final class SignedIn extends AbstractAuthenticationToken {

    private static final String SERVICE_ACCOUNT = "service-account-";

    private final Actor actor;

    private SignedIn(Actor actor) {
        super(actor.roles().stream().map(SimpleGrantedAuthority::new).toList());
        this.actor = actor;
        setAuthenticated(true);
    }

    /** Reads the caller from a checked token; {@link SignInCheck} has made sure that both names are there. */
    static SignedIn from(Jwt token) {
        String username = token.getClaimAsString("preferred_username");
        String name = username.startsWith(SERVICE_ACCOUNT) ? username.substring(SERVICE_ACCOUNT.length()) : username;
        String fullName = token.getClaimAsString("name");
        List<String> roles = token.getClaimAsStringList("roles");
        return new SignedIn(new Actor(token.getSubject(), name, fullName == null || fullName.isBlank() ? name : fullName,
                Actor.known(roles), token.getClaimAsString("merchant_id")));
    }

    @Override
    public Object getPrincipal() {
        return actor;
    }

    @Override
    public Object getCredentials() {
        return "";
    }
}
