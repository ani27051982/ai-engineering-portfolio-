package dev.akdubey.ledger.security;

import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.HttpMethod;
import org.springframework.http.server.PathContainer;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Who may use which route: permissions.json, which this project shares with the Python ledger. A route that is not
 * in it does not exist for anybody.
 *
 * @author Animesh Kumar Dubey
 */
public final class Permissions {

    static final String FILE = "permissions.json";
    private static final String THIS_VERSION = "java";

    /** One line of the table. {@code roles} is empty when any signed-in caller may use the route. */
    public record Rule(String method, PathPattern path, boolean open, List<String> roles) {

        String route() {
            return method + " " + path.getPatternString();
        }

        /** What a caller without the right role reads. */
        String needed() {
            return "this needs one of these roles: " + String.join(", ", roles);
        }
    }

    private final List<Rule> rules;

    private Permissions(List<Rule> rules) {
        this.rules = rules;
    }

    /** A jar without the table does not start. */
    public static Permissions load() throws IOException {
        try (InputStream in = new ClassPathResource(FILE).getInputStream()) {
            return parse(JsonMapper.shared().readTree(in));
        }
    }

    static Permissions parse(JsonNode table) {
        List<Rule> rules = new ArrayList<>();
        for (JsonNode line : table.get("routes")) {
            if (!line.path("only").asString(THIS_VERSION).equals(THIS_VERSION)) {
                continue;
            }
            String[] route = line.get("route").asString().split(" ");
            JsonNode allow = line.get("allow");
            List<String> roles = new ArrayList<>();
            if (allow.isArray()) {
                allow.forEach(role -> roles.add(knownRole(table, role.asString())));
            } else if (!allow.asString().equals("anyone") && !allow.asString().equals("signed-in")) {
                throw new IllegalStateException(FILE + " does not say who may use " + line.get("route"));
            }
            rules.add(new Rule(route[0], PathPatternParser.defaultInstance.parse(route[1]),
                    allow.isString() && allow.asString().equals("anyone"), List.copyOf(roles)));
        }
        // /accounts/balances before /accounts/{id}, as Spring MVC picks its handler.
        rules.sort(Comparator.comparing(Rule::path, PathPattern.SPECIFICITY_COMPARATOR));
        return new Permissions(List.copyOf(rules));
    }

    private static String knownRole(JsonNode table, String role) {
        if (!table.get("roles").has(role)) {
            throw new IllegalStateException(FILE + " names the unknown role " + role);
        }
        return role;
    }

    public List<Rule> rules() {
        return rules;
    }

    public Optional<Rule> ruleFor(HttpServletRequest request) {
        return ruleFor(request.getMethod(), request.getRequestURI());
    }

    /** HEAD is served by the GET handlers, so the same rule holds for it. */
    Optional<Rule> ruleFor(String method, String path) {
        String asked = method.equals(HttpMethod.HEAD.name()) ? HttpMethod.GET.name() : method;
        PathContainer parsed = PathContainer.parsePath(path);
        return rules.stream().filter(r -> r.method().equals(asked) && r.path().matches(parsed)).findFirst();
    }

    /** Whether a mapping of the application has its own line here; the names of path variables may differ. */
    boolean covers(String method, String pattern) {
        return rules.stream().anyMatch(r -> r.method().equals(method)
                && nameless(r.path().getPatternString()).equals(nameless(pattern)));
    }

    private static String nameless(String pattern) {
        return pattern.replaceAll("\\{[^/]*}", "{}");
    }
}
