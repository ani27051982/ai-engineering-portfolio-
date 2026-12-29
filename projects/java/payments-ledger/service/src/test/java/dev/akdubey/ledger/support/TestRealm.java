package dev.akdubey.ledger.support;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A stand-in for the Keycloak realm: it signs tokens with the same claims and serves its public keys, and it can be
 * switched off.
 *
 * @author Animesh Kumar Dubey
 */
public final class TestRealm implements AutoCloseable {

    public static final String AUDIENCE = "payments-ledger-java-api";
    private static final TestRealm SHARED = new TestRealm();

    private final HttpServer server;
    private final AtomicInteger asked = new AtomicInteger();
    private volatile RSAKey key = newKey("first");
    private volatile boolean away;

    public TestRealm() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.createContext("/", exchange -> {
            asked.incrementAndGet();
            byte[] keys = new JWKSet(key).toPublicJWKSet().toString().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(away ? 503 : 200, away ? -1 : keys.length);
            if (!away) {
                exchange.getResponseBody().write(keys);
            }
            exchange.close();
        });
        server.start();
    }

    /** One realm for every application context of the test run. */
    public static TestRealm shared() {
        return SHARED;
    }

    public String issuer() {
        return "http://localhost:" + server.getAddress().getPort() + "/realms/test";
    }

    /** The settings that switch sign-in on, as name=value. */
    public String[] settings() {
        return new String[] {"OIDC_ISSUER_URI=" + issuer(), "OIDC_AUDIENCE=" + AUDIENCE};
    }

    private static RSAKey newKey(String name) {
        try {
            return new RSAKeyGenerator(2048).keyID(name).generate();
        } catch (JOSEException e) {
            throw new IllegalStateException(e);
        }
    }

    public void changeKey(String name) {
        key = newKey(name);
    }

    public void away(boolean now) {
        away = now;
    }

    /** How often the keys were read. */
    public int asked() {
        return asked.get();
    }

    /** A person's token. */
    public String person(String name, String... roles) {
        return token(c -> c.subject("id-of-" + name).claim("preferred_username", name).claim("name", name + " Test")
                .claim("roles", List.of(roles)));
    }

    /** The token of a merchant's own system. */
    public String merchant(String merchantId) {
        return token(c -> c.subject("id-of-" + merchantId).claim("preferred_username", "service-account-" + merchantId)
                .claim("roles", List.of("merchant")).claim("merchant_id", merchantId));
    }

    /** A valid token without a caller; {@code change} adds or replaces claims. */
    public String token(Consumer<JWTClaimsSet.Builder> change) {
        Instant now = Instant.now();
        JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder().issuer(issuer()).audience(AUDIENCE)
                .issueTime(Date.from(now)).expirationTime(Date.from(now.plusSeconds(300)));
        change.accept(claims);
        try {
            SignedJWT token = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.getKeyID()).build(),
                    claims.build());
            token.sign(new RSASSASigner(key));
            return token.serialize();
        } catch (JOSEException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
