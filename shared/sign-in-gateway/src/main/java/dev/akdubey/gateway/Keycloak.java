// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.security.oauth2.client.endpoint.OAuth2AuthorizationCodeGrantRequest;
import org.springframework.security.oauth2.client.endpoint.OAuth2RefreshTokenGrantRequest;
import org.springframework.security.oauth2.client.endpoint.ReactiveOAuth2AccessTokenResponseClient;
import org.springframework.security.oauth2.client.endpoint.WebClientReactiveAuthorizationCodeTokenResponseClient;
import org.springframework.security.oauth2.client.endpoint.WebClientReactiveRefreshTokenTokenResponseClient;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.ClientAuthenticationMethod;
import org.springframework.security.oauth2.core.OAuth2AccessToken;
import org.springframework.security.oauth2.core.OAuth2AccessToken.TokenType;
import org.springframework.security.oauth2.core.OAuth2AuthorizationException;
import org.springframework.security.oauth2.core.OAuth2ErrorCodes;
import org.springframework.security.oauth2.core.OAuth2RefreshToken;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

/** Everything the gateway asks Keycloak. Each question has a time limit, and a breaker stops asking a dead server. */
@Component
public class Keycloak {
    /** The person signed out elsewhere, the account was switched off, or the session reached its end. */
    static class SignInEnded extends RuntimeException {
        SignInEnded() {
            super("The sign-in has ended", null, false, false);
        }
    }

    static final String REGISTRATION = "keycloak";
    static final Duration LONGEST = Duration.ofSeconds(4);
    private static final Duration QUICK = Duration.ofSeconds(2);
    private static final String ASSERTION = "client_assertion";
    private static final String ASSERTION_TYPE = "client_assertion_type";
    private static final String JWT_BEARER = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
    private final Settings settings;
    private final ClientRegistration registration;
    private final WebClient http = WebClient.builder().clientConnector(new ReactorClientHttpConnector(
            HttpClient.create().responseTimeout(LONGEST))).build();
    private final CircuitBreaker breaker;
    private final WebClientReactiveRefreshTokenTokenResponseClient renewals =
            new WebClientReactiveRefreshTokenTokenResponseClient();

    public Keycloak(Settings settings, CircuitBreakerRegistry breakers) {
        this.settings = settings;
        breaker = breakers.circuitBreaker(REGISTRATION);
        registration = ClientRegistration.withRegistrationId(REGISTRATION)
                .clientId(settings.clientId()).clientSecret(settings.clientSecret())
                .clientAuthenticationMethod(settings.assertionFile().isEmpty()
                        ? ClientAuthenticationMethod.CLIENT_SECRET_POST : ClientAuthenticationMethod.PRIVATE_KEY_JWT)
                .authorizationGrantType(AuthorizationGrantType.AUTHORIZATION_CODE)
                .redirectUri(settings.origin() + "/auth/callback/" + REGISTRATION)
                .scope("openid")
                .issuerUri(settings.issuer().toString())
                .authorizationUri(settings.issuer() + "/protocol/openid-connect/auth")
                .tokenUri(settings.internal("token")).jwkSetUri(settings.internal("certs"))
                .build();
        renewals.setWebClient(http);
        renewals.addParametersConverter(request -> proof());
    }

    ClientRegistration registration() {
        return registration;
    }

    /** Swaps the one-time code from the sign-in page for tokens. */
    ReactiveOAuth2AccessTokenResponseClient<OAuth2AuthorizationCodeGrantRequest> codes() {
        var client = new WebClientReactiveAuthorizationCodeTokenResponseClient();
        client.setWebClient(http);
        client.addParametersConverter(request -> proof());
        return client;
    }

    /** Read each time, because Kubernetes writes a new token into the file well before the old one ends. */
    private MultiValueMap<String, String> proof() {
        if (settings.assertionFile().isEmpty()) {
            return new LinkedMultiValueMap<>();
        }
        try {
            return MultiValueMap.fromSingleValue(Map.of(ASSERTION_TYPE, JWT_BEARER, ASSERTION,
                    Files.readString(Path.of(settings.assertionFile())).trim()));
        } catch (IOException error) {
            throw new UncheckedIOException("Cannot read OIDC_CLIENT_ASSERTION_FILE", error);
        }
    }

    /** A new pair of tokens. The old refresh token works only once, so the caller must not lose the answer. */
    Mono<Tokens> renew(Tokens old) {
        var access = new OAuth2AccessToken(TokenType.BEARER, old.access(), Instant.EPOCH, old.accessEnds());
        var request = new OAuth2RefreshTokenGrantRequest(registration, access,
                new OAuth2RefreshToken(old.refresh(), null));
        return Mono.defer(() -> renewals.getTokenResponse(request)).timeout(LONGEST)
                .map(answer -> new Tokens(answer.getAccessToken().getTokenValue(),
                        answer.getAccessToken().getExpiresAt(), answer.getRefreshToken().getTokenValue(),
                        old.signedIn()))
                .onErrorMap(OAuth2AuthorizationException.class, error ->
                        OAuth2ErrorCodes.INVALID_GRANT.equals(error.getError().getErrorCode()) ? new SignInEnded() : error)
                .transform(CircuitBreakerOperator.of(breaker));
    }

    /** Ends the person's session in Keycloak too, so that the next sign-in asks who they are. */
    Mono<Boolean> signOut(Tokens tokens) {
        MultiValueMap<String, String> form = new LinkedMultiValueMap<>(proof());
        form.add("client_id", settings.clientId());
        if (!settings.clientSecret().isEmpty()) {
            form.add("client_secret", settings.clientSecret());
        }
        form.add("refresh_token", tokens.refresh());
        return http.post().uri(settings.internal("logout")).body(BodyInserters.fromFormData(form)).retrieve()
                .toBodilessEntity().timeout(QUICK).map(done -> true).onErrorReturn(false);
    }

    /** True when the sign-in page can be expected to open. */
    Mono<Boolean> isUp() {
        return http.get().uri(settings.internal("certs")).retrieve().toBodilessEntity().timeout(QUICK)
                .map(done -> true).onErrorReturn(false);
    }
}
