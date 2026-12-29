package dev.frauddecisioning.security;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.jwk.source.JWKSourceBuilder;
import com.nimbusds.jose.jwk.source.JWKSetUnavailableException;
import com.nimbusds.jose.proc.JWSVerificationKeySelector;
import com.nimbusds.jose.proc.SecurityContext;
import com.nimbusds.jose.util.DefaultResourceRetriever;
import com.nimbusds.jwt.proc.DefaultJWTProcessor;
import dev.frauddecisioning.config.FraudProperties;
import java.net.URL;
import java.time.Duration;
import java.util.Set;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtClaimValidator;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.security.oauth2.jwt.JwtIssuerValidator;
import org.springframework.security.oauth2.jwt.JwtTimestampValidator;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.util.ConcurrentLruCache;

/**
 * Checks a token: the signature with Keycloak's public keys, who issued it, that it is for this API, that it has not
 * ended and that it says who it is for.
 *
 * <p>The keys are read again every ten minutes, and when a token names a new one. While Keycloak is away the last
 * keys go on working. Only when there are none at all is the answer {@link Unavailable}.
 *
 * @author Animesh Kumar Dubey
 */
public final class SignInCheck implements JwtDecoder {

    /** Keycloak could not be asked, which says nothing about the token. */
    public static final class Unavailable extends AuthenticationException {
        Unavailable(Throwable cause) {
            super("sign-in is not available right now; try again shortly", cause);
        }
    }

    private static final Duration KEYS_KEPT = Duration.ofMinutes(10);
    private static final int KEYCLOAK_TIMEOUT_MS = 3_000;
    /** Tokens with invented key names must not make this service ask Keycloak more often than this. */
    private static final long REST_MS = 10_000;
    private static final Set<JWSAlgorithm> ALGORITHMS =
            Set.of(JWSAlgorithm.RS256, JWSAlgorithm.PS256, JWSAlgorithm.ES256);

    private static final OAuth2TokenValidator<Jwt> STILL_GOOD = new JwtTimestampValidator(Duration.ofSeconds(5));

    private final NimbusJwtDecoder decoder;
    /** The payment switch sends one token with every payment for minutes, so its signature is checked once. */
    private final ConcurrentLruCache<String, Jwt> checked = new ConcurrentLruCache<>(1_000, this::check);

    public SignInCheck(FraudProperties.SignIn settings) {
        this(settings, KEYS_KEPT);
    }

    SignInCheck(FraudProperties.SignIn settings, Duration keysKept) {
        DefaultJWTProcessor<SecurityContext> processor = new DefaultJWTProcessor<>();
        processor.setJWSKeySelector(new JWSVerificationKeySelector<>(ALGORITHMS, keys(settings.keysUrl(), keysKept)));
        processor.setJWTClaimsSetVerifier((claims, context) -> {
        }); // the validators below check them
        decoder = new NimbusJwtDecoder(processor);
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                STILL_GOOD,
                new JwtClaimValidator<>("exp", end -> end != null),
                new JwtIssuerValidator(settings.issuer()),
                new JwtClaimValidator<java.util.Collection<String>>("aud",
                        audience -> audience != null && audience.contains(settings.audience())),
                new JwtClaimValidator<String>("sub", SignInCheck::isGiven),
                new JwtClaimValidator<String>("preferred_username", SignInCheck::isGiven)));
    }

    private static JWKSource<SecurityContext> keys(URL url, Duration kept) {
        return JWKSourceBuilder.create(url, new DefaultResourceRetriever(KEYCLOAK_TIMEOUT_MS, KEYCLOAK_TIMEOUT_MS))
                .cache(kept.toMillis(), 2L * KEYCLOAK_TIMEOUT_MS)
                .refreshAheadCache(false)
                .rateLimited(Math.min(REST_MS, kept.toMillis() / 2))
                .outageTolerantForever()
                .build();
    }

    private static boolean isGiven(String value) {
        return value != null && !value.isBlank();
    }

    @Override
    public Jwt decode(String token) {
        Jwt jwt = checked.get(token);
        if (STILL_GOOD.validate(jwt).hasErrors()) {
            checked.remove(token);
            throw new BadJwtException("the token has ended");
        }
        return jwt;
    }

    private Jwt check(String token) {
        try {
            return decoder.decode(token);
        } catch (BadJwtException e) {
            throw e;
        } catch (JwtException e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t instanceof JWKSetUnavailableException) {
                    throw new Unavailable(e);
                }
            }
            // The keys were read moments ago and none of them has this token's name.
            throw new BadJwtException("no key for this token", e);
        }
    }
}
