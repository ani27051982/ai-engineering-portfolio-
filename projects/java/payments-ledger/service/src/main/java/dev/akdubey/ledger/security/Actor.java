package dev.akdubey.ledger.security;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;

/**
 * The person or system behind a request.
 *
 * @param id         Keycloak's own id of the account: it stays the same when a name changes
 * @param name       what is written down beside a payment step: the user name, or the client id of a system
 * @param merchantId the merchant a merchant's system belongs to, from its token
 *
 * @author Animesh Kumar Dubey
 */
public record Actor(String id, String name, String fullName, Set<String> roles, String merchantId) {

    public static final String MERCHANT = "merchant";

    private static final Set<String> PEOPLE = Set.of("auditor", "payments-operator", "finance", "admin");

    /** Everybody, when sign-in is off: on your own computer without Docker. */
    public static final Actor LOCAL = new Actor("local", "local", "Local user", PEOPLE, null);

    /** The roles of this project. Keycloak has its own in the token too, such as the one that asks for a second step. */
    static Set<String> known(List<String> inToken) {
        return inToken == null ? Set.of() : inToken.stream()
                .filter(role -> MERCHANT.equals(role) || PEOPLE.contains(role)).collect(Collectors.toUnmodifiableSet());
    }

    /** Whoever sent the request that this thread works on. */
    public static Actor current() {
        Authentication found = SecurityContextHolder.getContext().getAuthentication();
        if (found == null || !(found.getPrincipal() instanceof Actor actor)) {
            throw new IllegalStateException("no actor: the request did not pass the sign-in check");
        }
        return actor;
    }

    /**
     * Whether this caller may know that something of {@code merchant} exists. A merchant's system is held to its own
     * merchant, unless the same account has a person's role too.
     */
    public boolean mayKnow(String merchant) {
        return !isMerchantOnly() || (merchantId != null && merchantId.equals(merchant));
    }

    public boolean isMerchantOnly() {
        return roles.equals(Set.of(MERCHANT));
    }
}
