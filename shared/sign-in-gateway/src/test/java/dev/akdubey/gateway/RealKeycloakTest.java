// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Both realm files with a real Keycloak: signing in, renewing, signing out, the second step and signed proofs. */
class RealKeycloakTest {
    private static final JsonMapper JSON = new JsonMapper();
    private static final RSAKey CLUSTER = StubKeycloak.key();
    private static final RSAKey SHOP = StubKeycloak.key();
    private static final List<String> SEEN = new CopyOnWriteArrayList<>();
    private static HttpServer stub;
    private static GenericContainer<?> keycloak;
    private static String base;

    @BeforeAll
    static void start() throws Exception {
        GatewayTest.REDIS.start();
        stub = HttpServer.create(new InetSocketAddress(0), 0);
        stub.createContext("/cluster-keys", exchange -> StubKeycloak.answer(exchange, 200,
                new JWKSet(CLUSTER.toPublicJWK()).toString()));
        stub.createContext("/.well-known/openid-configuration", exchange -> StubKeycloak.answer(exchange, 200,
                "{\"issuer\":\"https://cluster.example\",\"jwks_uri\":\"http://" + exchange.getRequestHeaders()
                        .getFirst("Host") + "/cluster-keys\"}"));
        stub.createContext("/shop-keys", exchange -> StubKeycloak.answer(exchange, 200,
                new JWKSet(SHOP.toPublicJWK()).toString()));
        stub.createContext("/v1", exchange -> {
            SEEN.add(exchange.getRequestHeaders().getFirst("Authorization").substring("Bearer ".length()));
            StubKeycloak.answer(exchange, 200, "{}");
        });
        stub.start();
        int port = stub.getAddress().getPort();
        Testcontainers.exposeHostPorts(port);
        String host = "http://host.testcontainers.internal:" + port;
        keycloak = new GenericContainer<>("keycloak/keycloak:26.8.4").withExposedPorts(8080)
                .withAccessToHost(true)
                .withCopyToContainer(Transferable.of(realm("realm-local.json", "local")),
                        "/opt/keycloak/data/import/local.json")
                // The test has no certificate, so this copy of the cloud realm may use http.
                .withCopyToContainer(Transferable.of(realm("realm-cloud.json", "cloud")
                                .replace("\"sslRequired\": \"all\"", "\"sslRequired\": \"none\"")),
                        "/opt/keycloak/data/import/cloud.json")
                .withEnv(Map.of("KC_BOOTSTRAP_ADMIN_USERNAME", "admin", "KC_BOOTSTRAP_ADMIN_PASSWORD", "admin",
                        "GATEWAY_SECRET", "gateway-secret", "DEMO_SHOP_SECRET", "shop-secret", "TEST_PASSWORD",
                        "test-password", "PROJECT_URL", "http://localhost:8080"))
                .withEnv("KUBERNETES_URL", host).withEnv("DEMO_SHOP_JWKS_URL", host + "/shop-keys")
                .withCommand("start-dev", "--import-realm")
                .waitingFor(Wait.forHttp("/realms/cloud").withStartupTimeout(Duration.ofMinutes(3)));
        keycloak.start();
        base = "http://localhost:" + keycloak.getMappedPort(8080);
    }

    @AfterAll
    static void stop() {
        keycloak.stop();
        stub.stop(0);
    }

    private static String realm(String file, String name) throws Exception {
        return Files.readString(Path.of("src/test/resources/realm", file))
                .replace("\"realm\": \"project\"", "\"realm\": \"" + name + "\"");
    }

    private static ConfigurableApplicationContext gateway(String realm, String... more) {
        String[] fixed = {"--server.port=0", "--management.server.port=0", "--API_URL=http://localhost:"
                + stub.getAddress().getPort(), "--OIDC_ISSUER_URI=" + base + "/realms/" + realm,
                "--OIDC_AUDIENCE=project-api", "--SESSION_KEYS=" + Settings.LOCAL_KEY, "--REDIS_URL=redis://"
                + GatewayTest.REDIS.getHost() + ":" + GatewayTest.REDIS.getMappedPort(6379), "--REDIS_PREFIX=" + realm};
        String[] all = Stream.of(fixed, more).flatMap(Arrays::stream).toArray(String[]::new);
        return new SpringApplicationBuilder(GatewayApplication.class).run(all);
    }

    private static String encode(Map<String, String> form) {
        return form.entrySet().stream().map(field -> field.getKey() + "="
                + URLEncoder.encode(field.getValue(), StandardCharsets.UTF_8)).collect(Collectors.joining("&"));
    }

    private static HttpResponse<String> post(Browser browser, String address, Map<String, String> form) throws Exception {
        return browser.call("POST", address, encode(form), "Content-Type", "application/x-www-form-urlencoded");
    }

    private static String find(String pattern, String text) {
        Matcher found = Pattern.compile(pattern).matcher(text);
        assertThat(found.find()).as(pattern + " in " + text).isTrue();
        return found.group(1).replace("&amp;", "&");
    }

    /** Fills in the name and the password on Keycloak's own page. */
    private static HttpResponse<String> password(Browser browser, String name, String password) throws Exception {
        String start = Browser.location(browser.get("/auth/sign-in?returnTo=/things"));
        String page = browser.get(Browser.location(browser.get(start))).body();
        return post(browser, find("action=\"([^\"]+)\"", page), Map.of("username", name, "password", password));
    }

    private static HttpResponse<String> back(Browser browser, HttpResponse<String> fromKeycloak) throws Exception {
        return browser.get(Browser.location(fromKeycloak).replaceFirst("http://localhost:\\d+", ""));
    }

    private static JsonNode claims(String token) throws Exception {
        return JSON.readTree(SignedJWT.parse(token).getPayload().toString());
    }

    private static List<String> roles(String token) throws Exception {
        return claims(token).get("roles").valueStream().map(JsonNode::asString).toList();
    }

    @Test
    void aTestPersonSignsInRenewsAndSignsOut() throws Exception {
        try (var gateway = gateway("local", "--OIDC_CLIENT_SECRET=gateway-secret", "--RENEW_EARLY=299s")) {
            Browser browser = new Browser(Integer.parseInt(gateway.getEnvironment().getProperty("local.server.port")));
            assertThat(password(browser, "finn", "wrong").body()).contains("Invalid username or password");
            assertThat(Browser.location(back(browser, password(browser, "finn", "test-password")))).isEqualTo("/things");
            assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(200);
            JsonNode claims = claims(SEEN.getLast());
            assertThat(claims.get("aud").toString()).contains("project-api");
            assertThat(claims.get("preferred_username").asString()).isEqualTo("finn");
            assertThat(claims.get("name").asString()).isEqualTo("Finn Finance");
            assertThat(roles(SEEN.getLast())).contains("viewer", "finance").doesNotContain("merchant");
            assertThat(claims.has("email")).isFalse();
            StubKeycloak.pause(1200);
            browser.get("/api/v1/things");
            assertThat(SEEN.getLast()).as("renewed").isNotEqualTo(SEEN.get(SEEN.size() - 2));

            var out = browser.call("POST", "/auth/sign-out", "", "X-XSRF-TOKEN", browser.cookie("XSRF-TOKEN"));
            assertThat(out.body()).isEqualTo("{\"signedOutEverywhere\":true}");
            String again = Browser.location(browser.get("/auth/start/keycloak"));
            assertThat(browser.get(again).body()).as("Keycloak asks again who this is").contains("name=\"password\"");
        }
    }

    private static String signed(RSAKey key, JWSAlgorithm algorithm, String issuer, String subject, String audience)
            throws Exception {
        var jwt = new SignedJWT(new JWSHeader.Builder(algorithm).keyID(key.getKeyID()).build(),
                new JWTClaimsSet.Builder().issuer(issuer).subject(subject).audience(audience)
                        .jwtID(UUID.randomUUID().toString()).issueTime(new Date()).notBeforeTime(new Date())
                        .expirationTime(Date.from(Instant.now().plusSeconds(55))).build());
        jwt.sign(new RSASSASigner(key));
        return jwt.serialize();
    }

    private static HttpResponse<String> systemToken(String realm, Map<String, String> proof) throws Exception {
        Map<String, String> form = new HashMap<>(proof);
        form.put("grant_type", "client_credentials");
        form.put("client_id", "demo-shop");
        return post(new Browser(0), base + "/realms/" + realm + "/protocol/openid-connect/token", form);
    }

    @Test
    void aSystemGetsATokenForItsOwnDataOnly() throws Exception {
        try (var gateway = gateway("local", "--OIDC_CLIENT_SECRET=gateway-secret")) {
            Browser shop = new Browser(Integer.parseInt(gateway.getEnvironment().getProperty("local.server.port")));
            String token = JSON.readTree(systemToken("local", Map.of("client_secret", "shop-secret")).body())
                    .get("access_token").asString();
            assertThat(shop.call("GET", "/api/v1/things", null, "Authorization", "Bearer " + token).statusCode())
                    .isEqualTo(200);
            assertThat(claims(token).get("merchant_id").asString()).isEqualTo("m-1");
            assertThat(roles(token)).containsExactly("merchant");
        }
    }

    @Test
    void inTheCloudASystemProvesItselfWithItsOwnKey() throws Exception {
        String issuer = base + "/realms/cloud";
        String type = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
        var good = systemToken("cloud", Map.of("client_assertion_type", type, "client_assertion",
                signed(SHOP, JWSAlgorithm.PS256, "demo-shop", "demo-shop", issuer)));
        assertThat(good.statusCode()).as(good.body()).isEqualTo(200);
        var stranger = systemToken("cloud", Map.of("client_assertion_type", type, "client_assertion",
                signed(CLUSTER, JWSAlgorithm.PS256, "demo-shop", "demo-shop", issuer)));
        assertThat(stranger.statusCode()).isEqualTo(400);
        assertThat(systemToken("cloud", Map.of("client_secret", "shop-secret")).statusCode()).isEqualTo(400);
    }

    private static void admin(String method, String path, String body) throws Exception {
        var answer = post(new Browser(0), base + "/realms/master/protocol/openid-connect/token",
                Map.of("grant_type", "password", "client_id", "admin-cli", "username", "admin", "password", "admin"));
        String token = JSON.readTree(answer.body()).get("access_token").asString();
        var done = new Browser(0).call(method, base + "/admin/realms/cloud" + path, body, "Authorization",
                "Bearer " + token, "Content-Type", "application/json");
        assertThat(done.statusCode()).as(done.body()).isBetween(200, 204);
    }

    private static String newPerson(String name, String... roles) throws Exception {
        admin("POST", "/partialImport", "{\"ifResourceExists\":\"FAIL\",\"users\":[{\"username\":\"" + name
                + "\",\"enabled\":true,\"firstName\":\"A\",\"lastName\":\"B\",\"email\":\"" + name
                + "@example.test\",\"emailVerified\":true,\"realmRoles\":[\"" + String.join("\",\"", roles)
                + "\"],\"credentials\":[{\"type\":\"password\",\"value\":\"a-long-password\"}]}]}");
        return name;
    }

    private static String codeFor(String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA1");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA1"));
        byte[] hash = mac.doFinal(ByteBuffer.allocate(8).putLong(Instant.now().getEpochSecond() / 30).array());
        int from = hash[hash.length - 1] & 0xf;
        return "%06d".formatted((ByteBuffer.wrap(hash, from, 4).getInt() & 0x7fffffff) % 1_000_000);
    }

    @Test
    void inTheCloudAnImportantRoleNeedsASecondStepAndTheGatewayNoPassword() throws Exception {
        Path proof = Files.createTempFile("service-account", ".jwt");
        try (var gateway = gateway("cloud", "--OIDC_CLIENT_ASSERTION_FILE=" + proof)) {
            int port = Integer.parseInt(gateway.getEnvironment().getProperty("local.server.port"));
            Files.writeString(proof, signed(CLUSTER, JWSAlgorithm.RS256, "https://cluster.example",
                    "system:serviceaccount:shop:gateway", base + "/realms/cloud"));
            Browser looks = new Browser(port);
            assertThat(Browser.location(back(looks, password(looks, newPerson("vera", "viewer"), "a-long-password"))))
                    .as("a viewer needs no code").isEqualTo("/things");
            assertThat(looks.get("/api/v1/things").statusCode()).isEqualTo(200);

            Browser pays = new Browser(port);
            String setUp = pays.get(Browser.location(password(pays, newPerson("finn", "viewer", "finance"),
                    "a-long-password"))).body();
            String secret = find("name=\"totpSecret\" value=\"([^\"]+)\"", setUp);
            var done = post(pays, find("action=\"([^\"]+)\"", setUp),
                    Map.of("totpSecret", secret, "totp", codeFor(secret), "userLabel", "phone"));
            assertThat(Browser.location(back(pays, done))).isEqualTo("/things");
            assertThat(pays.get("/api/v1/things").statusCode()).isEqualTo(200);

            Browser later = new Browser(port);
            assertThat(password(later, "finn", "a-long-password").body()).as("the password alone").contains("name=\"otp\"");

            Files.writeString(proof, signed(CLUSTER, JWSAlgorithm.RS256, "https://cluster.example",
                    "system:serviceaccount:other:gateway", base + "/realms/cloud"));
            Browser fooled = new Browser(port);
            assertThat(Browser.location(back(fooled, password(fooled, "vera", "a-long-password"))))
                    .as("a pod from another namespace").isEqualTo("/auth/failed");
        }
    }
}
