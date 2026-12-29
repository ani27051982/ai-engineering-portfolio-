package dev.frauddecisioning.security;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;

/**
 * The person or system behind a request.
 *
 * @param id   Keycloak's own id of the account: it stays the same when a name changes
 * @param name what is written down beside a decision: the user name, or the client id of a system
 *
 * @author Animesh Kumar Dubey
 */
public record Actor(String id, String name, String fullName, Set<String> roles) {

    private static final String ANALYST = "analyst";
    private static final Set<String> PEOPLE = Set.of("viewer", ANALYST, "admin");
    private static final String SYSTEM = "payment-switch";

    /** Everybody, when sign-in is off: on your own computer without Docker. */
    public static final Actor LOCAL = new Actor("local", "local", "Local user", PEOPLE);

    /** The roles of this project. Keycloak has its own in the token too, such as the one that asks for a second step. */
    static Set<String> known(List<String> inToken) {
        return inToken == null ? Set.of() : inToken.stream()
                .filter(role -> SYSTEM.equals(role) || PEOPLE.contains(role)).collect(Collectors.toUnmodifiableSet());
    }

    /** Whoever sent the request that this thread works on. */
    public static Actor current() {
        Authentication found = SecurityContextHolder.getContext().getAuthentication();
        if (found == null || !(found.getPrincipal() instanceof Actor actor)) {
            throw new IllegalStateException("no actor: the request did not pass the sign-in check");
        }
        return actor;
    }

    /** Which account paid, and with which device, is for the people who decide about it. */
    public boolean maySeeAccounts() {
        return roles.contains(ANALYST);
    }
}
