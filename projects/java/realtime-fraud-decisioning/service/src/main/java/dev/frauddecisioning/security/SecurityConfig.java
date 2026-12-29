package dev.frauddecisioning.security;

import dev.frauddecisioning.config.FraudProperties;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.webmvc.error.ErrorController;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.AuthenticationTrustResolverImpl;
import org.springframework.security.authorization.AuthorizationDecision;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.servlet.mvc.method.RequestMappingInfoHandlerMapping;
import tools.jackson.databind.ObjectMapper;

/**
 * The lock on the API. With OIDC_ISSUER_URI every route except the probes needs a token of the realm, and the table
 * in permissions.json says which roles may use it. Without it, sign-in is off and everybody is {@link Actor#LOCAL};
 * the service then answers to its own computer only (PlatformEnvironmentPostProcessor) and refuses a real database.
 *
 * <p>There is no cookie and no session here, so there is nothing to forge: the gateway holds the session and sends
 * the token.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
public class SecurityConfig {

    private static final Logger log = LoggerFactory.getLogger(SecurityConfig.class);
    static final String SIGN_IN_FIRST = "sign in first";
    static final String SIGN_IN_AGAIN = "the sign-in has ended or is not valid; sign in again";

    @Bean
    Permissions permissions() throws IOException {
        return Permissions.load();
    }

    @Bean
    SecurityFilterChain api(HttpSecurity http, FraudProperties props, Permissions permissions, ObjectMapper mapper,
                            Environment env) throws Exception {
        http.csrf(AbstractHttpConfigurer::disable).logout(AbstractHttpConfigurer::disable)
                .requestCache(AbstractHttpConfigurer::disable)
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS));
        if (props.signIn().isOff()) {
            if (env.matchesProfiles("postgres")) {
                throw new IllegalStateException("the service is on a real database, so sign-in must be on: set"
                        + " OIDC_ISSUER_URI and OIDC_AUDIENCE (docker compose does it)");
            }
            log.warn("Sign-in is off: everybody who can reach this service may do everything");
            return http.anonymous(a -> a.principal(Actor.LOCAL).authorities(AuthorityUtils.createAuthorityList(
                    Actor.LOCAL.roles()))).authorizeHttpRequests(a -> a.anyRequest().permitAll()).build();
        }
        Refusals refusals = new Refusals(permissions, mapper);
        SignInCheck check = new SignInCheck(props.signIn());
        log.info("Sign-in is on: tokens of {} for {}", props.signIn().issuer(), props.signIn().audience());
        return http
                .oauth2ResourceServer(o -> o.jwt(j -> j.decoder(check).jwtAuthenticationConverter(SignedIn::from))
                        .authenticationEntryPoint(refusals::notSignedIn).accessDeniedHandler((q, r, e) -> refusals.denied(q, r)))
                .exceptionHandling(e -> e.authenticationEntryPoint(refusals::notSignedIn)
                        .accessDeniedHandler((q, r, x) -> refusals.denied(q, r)))
                .authorizeHttpRequests(a -> a
                        .dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
                        .anyRequest().access((who, context) -> new AuthorizationDecision(
                                may(who.get(), permissions.ruleFor(context.getRequest())))))
                .build();
    }

    private static boolean may(Authentication who, Optional<Permissions.Rule> rule) {
        if (rule.isEmpty()) {
            return false;
        }
        if (rule.get().open()) {
            return true;
        }
        List<String> roles = rule.get().roles();
        return new AuthenticationTrustResolverImpl().isAuthenticated(who) && (roles.isEmpty()
                || who.getAuthorities().stream().anyMatch(a -> roles.contains(a.getAuthority())));
    }

    /** Stops the start when a route has no line in the table, so nobody can add an open one by mistake. */
    @Bean
    SmartInitializingSingleton everyRouteIsInTheTable(ApplicationContext context, Permissions permissions) {
        return () -> context.getBeansOfType(RequestMappingInfoHandlerMapping.class).values().stream()
                .flatMap(mapping -> mapping.getHandlerMethods().entrySet().stream())
                .filter(e -> !ErrorController.class.isAssignableFrom(e.getValue().getBeanType()))
                .forEach(e -> requireInTable(e.getKey(), permissions));
    }

    static void requireInTable(org.springframework.web.servlet.mvc.method.RequestMappingInfo route,
                               Permissions permissions) {
        boolean covered = !route.getMethodsCondition().getMethods().isEmpty()
                && route.getPatternValues().stream().allMatch(path -> route.getMethodsCondition().getMethods().stream()
                .allMatch(method -> permissions.covers(method.name(), path)));
        if (!covered) {
            throw new IllegalStateException(route + " has no line in " + Permissions.FILE);
        }
    }

    /** The answers of a closed door, as problem+json like every other error. */
    record Refusals(Permissions permissions, ObjectMapper mapper) {

        void notSignedIn(HttpServletRequest request, HttpServletResponse response, AuthenticationException why)
                throws IOException {
            if (why instanceof SignInCheck.Unavailable) {
                response.setHeader(HttpHeaders.RETRY_AFTER, "10");
                write(HttpStatus.SERVICE_UNAVAILABLE, why.getMessage(), response);
                return;
            }
            response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
            write(HttpStatus.UNAUTHORIZED,
                    request.getHeader(HttpHeaders.AUTHORIZATION) == null ? SIGN_IN_FIRST : SIGN_IN_AGAIN, response);
        }

        void denied(HttpServletRequest request, HttpServletResponse response) throws IOException {
            Optional<Permissions.Rule> rule = permissions.ruleFor(request);
            if (rule.isEmpty()) {
                write(HttpStatus.NOT_FOUND, "no " + request.getMethod() + " route for " + request.getRequestURI(), response);
            } else {
                write(HttpStatus.FORBIDDEN, rule.get().needed(), response);
            }
        }

        private void write(HttpStatus status, String detail, HttpServletResponse response) throws IOException {
            response.setStatus(status.value());
            response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
            Map<String, Object> problem = new LinkedHashMap<>();
            problem.put("title", status.getReasonPhrase());
            problem.put("status", status.value());
            problem.put("detail", detail);
            response.getOutputStream().write(mapper.writeValueAsBytes(problem));
        }
    }
}
