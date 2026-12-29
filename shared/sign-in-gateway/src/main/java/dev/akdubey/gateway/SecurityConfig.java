// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.util.Locale;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.security.autoconfigure.actuate.web.reactive.EndpointRequest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.SecurityWebFiltersOrder;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.client.endpoint.OAuth2AuthorizationCodeGrantRequest;
import org.springframework.security.oauth2.client.endpoint.ReactiveOAuth2AccessTokenResponseClient;
import org.springframework.security.oauth2.client.registration.InMemoryReactiveClientRegistrationRepository;
import org.springframework.security.oauth2.client.registration.ReactiveClientRegistrationRepository;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizationRequestCustomizers;
import org.springframework.security.oauth2.client.web.server.DefaultServerOAuth2AuthorizationRequestResolver;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.ServerAuthenticationEntryPoint;
import org.springframework.security.web.server.authentication.RedirectServerAuthenticationFailureHandler;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.security.web.server.csrf.CookieServerCsrfTokenRepository;
import org.springframework.security.web.server.csrf.CsrfToken;
import org.springframework.security.web.server.csrf.CsrfWebFilter;
import org.springframework.security.web.server.csrf.ServerCsrfTokenRequestAttributeHandler;
import org.springframework.security.web.server.savedrequest.NoOpServerRequestCache;
import org.springframework.security.web.server.util.matcher.AndServerWebExchangeMatcher;
import org.springframework.security.web.server.util.matcher.NegatedServerWebExchangeMatcher;
import org.springframework.security.web.server.util.matcher.PathPatternParserServerWebExchangeMatcher;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher.MatchResult;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatchers;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.util.UriComponentsBuilder;
import reactor.core.publisher.Mono;

/**
 * Two ways in. A system sends its own token with each request and has no session. A browser has a session and never a
 * token. The API behind checks the token and the role again.
 */
@Configuration
@EnableWebFluxSecurity
public class SecurityConfig {
    private static final String API = "/api/**";
    private static final String CALLBACK = "/auth/callback/{registrationId}";
    private static final String BEARER = "bearer ";

    /** A person's token works only through their session, so a copy of one opens nothing here. */
    @Bean
    OAuth2TokenValidator<Jwt> onlySystems(Settings settings) {
        return token -> settings.clientId().equals(token.getClaimAsString("azp"))
                ? OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token",
                        "This token belongs to a browser session", null))
                : OAuth2TokenValidatorResult.success();
    }

    @Bean
    ReactiveClientRegistrationRepository registrations(Keycloak keycloak) {
        return new InMemoryReactiveClientRegistrationRepository(keycloak.registration());
    }

    @Bean
    ReactiveOAuth2AccessTokenResponseClient<OAuth2AuthorizationCodeGrantRequest> codes(Keycloak keycloak) {
        return keycloak.codes();
    }

    private static Mono<MatchResult> carriesToken(ServerWebExchange exchange) {
        String value = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        return value != null && value.toLowerCase(Locale.ROOT).startsWith(BEARER) ? MatchResult.match()
                : MatchResult.notMatch();
    }

    @Bean
    @Order(1)
    SecurityWebFilterChain systems(ServerHttpSecurity http) {
        return http.securityMatcher(SecurityConfig::carriesToken)
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
                .requestCache(cache -> cache.requestCache(NoOpServerRequestCache.getInstance()))
                .authorizeExchange(paths -> paths.pathMatchers(API).authenticated().anyExchange().denyAll())
                .oauth2ResourceServer(oauth -> oauth
                        .authenticationEntryPoint((exchange, error) -> Problems.write(exchange,
                                HttpStatus.UNAUTHORIZED, "The access token is missing or not valid"))
                        .jwt(Customizer.withDefaults()))
                .exceptionHandling(errors -> errors.accessDeniedHandler((exchange, error) -> Problems.write(exchange,
                        HttpStatus.FORBIDDEN, "A token opens only the API")))
                .build();
    }

    @Bean
    @Order(2)
    SecurityWebFilterChain browsers(ServerHttpSecurity http, ReactiveClientRegistrationRepository registrations,
            SignInFlow flow, Settings settings, @Value("${gateway.screens-own-forgery-check}") String ownCheck) {
        var requests = new DefaultServerOAuth2AuthorizationRequestResolver(registrations,
                new PathPatternParserServerWebExchangeMatcher(SignInFlow.START + "/{registrationId}"));
        requests.setAuthorizationRequestCustomizer(OAuth2AuthorizationRequestCustomizers.withPkce());
        ServerWebExchangeMatcher callback = new PathPatternParserServerWebExchangeMatcher(CALLBACK, HttpMethod.GET);
        return http.csrf(csrf -> csrf
                        .csrfTokenRepository(forgeryCookie(settings))
                        // The page sends back exactly what is in the cookie, which another site cannot read.
                        .csrfTokenRequestHandler(new ServerCsrfTokenRequestAttributeHandler())
                        .requireCsrfProtectionMatcher(new AndServerWebExchangeMatcher(
                                CsrfWebFilter.DEFAULT_CSRF_MATCHER,
                                new NegatedServerWebExchangeMatcher(ServerWebExchangeMatchers.pathMatchers(ownCheck))))
                        .accessDeniedHandler((exchange, error) -> Problems.write(exchange, HttpStatus.FORBIDDEN,
                                "The anti-forgery header is missing or old. Reload the page and try again.")))
                .addFilterAfter((exchange, chain) -> giveForgeryCookie(exchange).then(chain.filter(exchange)),
                        SecurityWebFiltersOrder.CSRF)
                .requestCache(cache -> cache.requestCache(NoOpServerRequestCache.getInstance()))
                .httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
                .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
                .authorizeExchange(paths -> {
                    paths.pathMatchers("/fallback/**").denyAll().pathMatchers(API).authenticated()
                            .pathMatchers("/auth/**").permitAll()
                            // On the port for the inside, which has no way in from outside. Kubernetes and Docker ask here.
                            .matchers(EndpointRequest.toAnyEndpoint()).permitAll();
                    if (settings.screensNeedSession()) {
                        paths.anyExchange().authenticated();
                    } else {
                        paths.anyExchange().permitAll();
                    }
                })
                .oauth2Login(login -> login.authorizationRequestResolver(requests).authenticationMatcher(callback)
                        .authenticationSuccessHandler(flow::signedIn)
                        .authenticationFailureHandler(new RedirectServerAuthenticationFailureHandler("/auth/failed")))
                .logout(logout -> logout.requiresLogout(ServerWebExchangeMatchers.pathMatchers(HttpMethod.POST,
                                SignInFlow.SIGN_OUT))
                        .logoutHandler(flow::end).logoutSuccessHandler(flow::signedOut))
                .exceptionHandling(errors -> errors.authenticationEntryPoint(signInFirst()))
                .build();
    }

    private static CookieServerCsrfTokenRepository forgeryCookie(Settings settings) {
        var repository = CookieServerCsrfTokenRepository.withHttpOnlyFalse();
        repository.setCookieCustomizer(cookie -> cookie.path("/").secure(settings.secure()).sameSite("Lax"));
        return repository;
    }

    /** Spring writes the cookie only when somebody asks for the token, so the first call of a page asks. */
    private static Mono<Void> giveForgeryCookie(ServerWebExchange exchange) {
        Mono<CsrfToken> token = exchange.getRequiredAttribute(CsrfToken.class.getName());
        String path = exchange.getRequest().getPath().value();
        return path.startsWith("/api/") || path.startsWith("/auth/") ? token.then() : Mono.empty();
    }

    /** A page that calls the API gets a plain 401 and shows its button. The address bar goes to the sign-in page. */
    private static ServerAuthenticationEntryPoint signInFirst() {
        return (exchange, error) -> {
            String path = exchange.getRequest().getPath().value();
            if (path.startsWith("/api/") || !HttpMethod.GET.equals(exchange.getRequest().getMethod())) {
                return Problems.write(exchange, HttpStatus.UNAUTHORIZED, "Sign in first");
            }
            exchange.getResponse().setStatusCode(HttpStatus.FOUND);
            exchange.getResponse().getHeaders().setLocation(UriComponentsBuilder.fromPath(SignInFlow.SIGN_IN)
                    .queryParam(SignInFlow.RETURN_TO, "{path}").encode().build(path));
            return exchange.getResponse().setComplete();
        };
    }
}
