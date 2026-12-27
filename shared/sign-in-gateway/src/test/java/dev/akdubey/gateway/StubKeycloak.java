// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.KeyUse;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** The parts of Keycloak that the gateway talks to, with switches for everything that can go wrong. */
final class StubKeycloak {
    static final String CLIENT = "gateway";
    static final String AUDIENCE = "project-api";
    static final RSAKey KEY = key();
    /** What the next answers look like: ok, broken (500), silent, or no-refresh. */
    volatile String mood = "ok";
    volatile long life = 300;
    volatile long delay;
    final AtomicInteger renewals = new AtomicInteger();
    final List<String> signOuts = new CopyOnWriteArrayList<>();
    final List<Map<String, String>> forms = new CopyOnWriteArrayList<>();
    /** The refresh token that works now, by person. */
    private final Map<String, String> current = new ConcurrentHashMap<>();
    private final HttpServer server;

    StubKeycloak() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException error) {
            throw new IllegalStateException(error);
        }
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String base = "/realms/project/protocol/openid-connect/";
        server.createContext(base + "certs", exchange -> answer(exchange, "broken".equals(mood) ? 500 : 200,
                new JWKSet(KEY.toPublicJWK()).toString()));
        server.createContext(base + "token", this::token);
        server.createContext(base + "logout", exchange -> {
            signOuts.add(form(exchange).get("refresh_token"));
            answer(exchange, "ok".equals(mood) ? 204 : 500, "");
        });
        server.start();
    }

    static RSAKey key() {
        try {
            return new RSAKeyGenerator(2048).keyID("k1").keyUse(KeyUse.SIGNATURE).generate();
        } catch (JOSEException error) {
            throw new IllegalStateException(error);
        }
    }

    String issuer() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/realms/project";
    }

    /** The account was switched off, or the person signed out elsewhere. */
    void end(String person) {
        current.put(person, "nothing");
    }

    private void token(HttpExchange exchange) throws IOException {
        Map<String, String> form = form(exchange);
        forms.add(form);
        pause(delay);
        if ("silent".equals(mood)) {
            pause(8000);
        }
        if ("broken".equals(mood)) {
            answer(exchange, 500, "{}");
            return;
        }
        String person;
        String nonce = null;
        if ("refresh_token".equals(form.get("grant_type"))) {
            renewals.incrementAndGet();
            person = form.get("refresh_token").split("~")[0];
            if (!form.get("refresh_token").equals(current.get(person))) {
                answer(exchange, 400, "{\"error\":\"invalid_grant\",\"error_description\":\"Session not active\"}");
                return;
            }
        } else {
            String[] code = form.get("code").split("~");
            person = code[0];
            nonce = code[1];
            if (!code[2].equals(challenge(form.get("code_verifier"))) || !"secret".equals(form.get("client_secret"))) {
                answer(exchange, 400, "{\"error\":\"invalid_grant\"}");
                return;
            }
        }
        String refresh = person + "~" + UUID.randomUUID();
        current.put(person, refresh);
        answer(exchange, 200, "{\"token_type\":\"Bearer\",\"expires_in\":" + life + ",\"access_token\":\""
                + access(person, CLIENT, AUDIENCE, life, KEY) + "\",\"refresh_token\":\"" + refresh + "\",\"id_token\":\""
                + sign(claims(person, 300).audience(CLIENT).claim("nonce", nonce), KEY) + "\"}");
    }

    private JWTClaimsSet.Builder claims(String person, long seconds) {
        return new JWTClaimsSet.Builder().issuer(issuer()).subject(person).issueTime(new Date())
                .expirationTime(Date.from(Instant.now().plusSeconds(seconds)));
    }

    String access(String person, String client, String audience, long seconds, RSAKey signer) {
        return sign(claims(person, seconds).audience(audience).claim("azp", client).jwtID(UUID.randomUUID().toString()),
                signer);
    }

    private static String sign(JWTClaimsSet.Builder claims, RSAKey signer) {
        try {
            SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("k1").build(), claims.build());
            jwt.sign(new RSASSASigner(signer));
            return jwt.serialize();
        } catch (JOSEException error) {
            throw new IllegalStateException(error);
        }
    }

    private static String challenge(String verifier) {
        try {
            return Base64.getUrlEncoder().withoutPadding().encodeToString(MessageDigest.getInstance("SHA-256")
                    .digest(verifier.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException error) {
            throw new IllegalStateException(error);
        }
    }

    static Map<String, String> query(String text) {
        return Stream.of(text.split("&")).map(pair -> pair.split("=", 2)).collect(Collectors.toMap(pair -> pair[0],
                pair -> URLDecoder.decode(pair[1], StandardCharsets.UTF_8)));
    }

    private static Map<String, String> form(HttpExchange exchange) throws IOException {
        return query(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
    }

    static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    static void answer(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.getResponseHeaders().add("Server", "secret-version");
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
