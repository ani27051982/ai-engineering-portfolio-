// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import reactor.core.publisher.Mono;

/** The gateway as it runs: real HTTP on all sides, a real Redis, and a Keycloak that can be told to fail. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = {
        "API_TIMEOUT=700ms", "gateway.limiter-check=PT0.2S", "management.server.port=0", "MAX_CONCURRENT_CALLS=60",
        "management.logging.export.otlp.enabled=true", "management.tracing.export.enabled=true",
        "management.otlp.metrics.export.enabled=true", "management.otlp.metrics.export.step=1s",
        "management.opentelemetry.logging.export.schedule-delay=PT0.2S", "BREAKER_REST=60s", "LIMIT_PERSON_RATE=20",
        "LIMIT_PERSON_BURST=60", "UPLOAD_PATHS=/api/v1/files", "OIDC_AUDIENCE=" + StubKeycloak.AUDIENCE,
        "OIDC_CLIENT_SECRET=secret", "SESSION_KEYS=" + Settings.LOCAL_KEY, "SESSION_MAX=1h"})
@DirtiesContext
class GatewayTest {
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:8-alpine").withExposedPorts(6379);
    private static final StubKeycloak KEYCLOAK = new StubKeycloak();
    private static final List<String> SEEN = new CopyOnWriteArrayList<>();
    private static final List<String> LOGS = new CopyOnWriteArrayList<>();
    private static final List<String> METRICS = new CopyOnWriteArrayList<>();
    private static final HttpServer STUB = start();
    private static volatile int code;
    private static volatile long delay;
    @Value("${local.server.port}")
    private int port;
    @Value("${local.management.port}")
    private int managementPort;
    @Autowired
    private CircuitBreakerRegistry breakers;
    @Autowired
    private BulkheadRegistry bulkheads;
    @Autowired
    private MeterRegistry meters;
    @Autowired
    private ApplicationContext context;
    @Autowired
    private LogExport logExport;
    @Autowired
    private ReactiveStringRedisTemplate redis;
    @Autowired
    private Settings settings;

    private static HttpServer start() {
        REDIS.start();
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.createContext("/v1/traces", exchange -> StubKeycloak.answer(exchange, 200, "{}"));
            server.createContext("/v1/logs", exchange -> keep(exchange, LOGS));
            server.createContext("/v1/metrics", exchange -> keep(exchange, METRICS));
            server.createContext("/", exchange -> {
                SEEN.add("screens " + headers(exchange));
                StubKeycloak.answer(exchange, 200, "the screens");
            });
            for (String path : List.of("/v1/things", "/v1/files", "/v1/me")) {
                server.createContext(path, GatewayTest::api);
            }
            server.start();
            return server;
        } catch (IOException error) {
            throw new IllegalStateException(error);
        }
    }

    private static void api(HttpExchange exchange) throws IOException {
        exchange.getRequestBody().readAllBytes();
        SEEN.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " " + headers(exchange));
        StubKeycloak.pause(delay);
        StubKeycloak.answer(exchange, code, "{\"ok\":true}");
    }

    private static String headers(HttpExchange exchange) {
        var headers = exchange.getRequestHeaders();
        return "token=" + headers.getFirst("Authorization") + " cookie=" + headers.getFirst("Cookie") + " role="
                + headers.getFirst("X-Role") + " trace=" + headers.getFirst("traceparent");
    }

    private static void keep(HttpExchange exchange, List<String> into) throws IOException {
        into.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        StubKeycloak.answer(exchange, 200, "{}");
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        String stub = "http://127.0.0.1:" + STUB.getAddress().getPort();
        registry.add("API_URL", () -> stub);
        registry.add("SCREENS_URL", () -> stub);
        registry.add("OIDC_ISSUER_URI", KEYCLOAK::issuer);
        registry.add("REDIS_URL", () -> "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        registry.add("OTEL_EXPORTER_OTLP_ENDPOINT", () -> stub);
    }

    @BeforeEach
    void reset() {
        SEEN.clear();
        code = 200;
        delay = 0;
        KEYCLOAK.mood = "ok";
        KEYCLOAK.life = 300;
        KEYCLOAK.delay = 0;
        KEYCLOAK.renewals.set(0);
        KEYCLOAK.signOuts.clear();
        breakers.getAllCircuitBreakers().forEach(breaker -> breaker.reset());
    }

    private Browser browser() {
        return new Browser(port);
    }

    private static String someone() {
        return "p-" + UUID.randomUUID();
    }

    private Browser signedIn(String person) throws Exception {
        Browser browser = browser();
        browser.get("/api/v1/me");
        assertThat(browser.signIn(person, "/").statusCode()).isEqualTo(303);
        return browser;
    }

    private static String system(String name) {
        return "Bearer " + KEYCLOAK.access(name, "demo-shop", StubKeycloak.AUDIENCE, 300, StubKeycloak.KEY);
    }

    private HttpResponse<String> change(Browser browser, String path, String body) throws Exception {
        return browser.call("POST", path, body, "X-XSRF-TOKEN", String.valueOf(browser.cookie("XSRF-TOKEN")));
    }

    // Signing in

    @Test
    void withoutASignInThePageLoadsAndTheApiStaysShut() throws Exception {
        Browser browser = browser();
        assertThat(browser.call("GET", "/orders/7", null, "Authorization", "Basic eDp5", "Cookie", "a=b").body())
                .isEqualTo("the screens");
        assertThat(SEEN.getFirst()).contains("token=null cookie=null");
        var nobody = browser.get("/api/v1/me");
        assertThat(nobody.statusCode()).isEqualTo(401);
        assertThat(nobody.body()).contains("Sign in first");
        assertThat(nobody.headers().firstValue("Content-Type")).contains("application/problem+json");
        assertThat(nobody.headers().firstValue("X-Trace-Id")).isPresent();
        assertThat(browser.cookie("XSRF-TOKEN")).as("ready for the first change").isNotNull();
        assertThat(browser.cookie("session")).as("no session for a visitor").isNull();
        assertThat(browser.get("/fallback/writes").statusCode()).isEqualTo(302);
        assertThat(browser.call("POST", "/", "x", "X-XSRF-TOKEN", browser.cookie("XSRF-TOKEN")).statusCode())
                .isEqualTo(404);
        assertThat(SEEN).hasSize(1);
    }

    @Test
    void aSignInGivesTheBrowserACookieAndTheApiAToken() throws Exception {
        Browser browser = browser();
        String person = someone();
        browser.get("/auth/sign-in?returnTo=/x");
        String before = browser.cookie("session");
        var back = browser.signIn(person, "/payments?id=7%26x=1");
        assertThat(Browser.location(back)).isEqualTo("/payments?id=7&x=1");
        String cookie = back.headers().allValues("Set-Cookie").stream().filter(value -> value.startsWith("session="))
                .findFirst().orElseThrow();
        assertThat(cookie).containsIgnoringCase("HttpOnly").contains("SameSite=Lax", "Path=/").doesNotContain("Max-Age");
        assertThat(browser.cookie("session")).as("a new number, so a planted one is worthless").isNotEqualTo(before);

        var answer = browser.call("GET", "/api/v1/things?limit=5", null, "X-Role", "admin", "Authorization", "Basic eDp5");
        assertThat(answer.statusCode()).isEqualTo(200);
        assertThat(answer.headers().firstValue("Server")).isEmpty();
        assertThat(answer.headers().firstValue("Cache-Control").orElseThrow()).contains("no-store");
        assertThat(SEEN.getLast()).startsWith("GET /v1/things?limit=5 token=Bearer ey").contains("cookie=null role=null")
                .contains(answer.headers().firstValue("X-Trace-Id").orElseThrow());
        String token = SEEN.getLast().replaceAll(".*Bearer (\\S+) .*", "$1");
        assertThat(back.headers().toString() + answer.headers() + answer.body() + browser.jar.getCookieStore().getCookies())
                .doesNotContain(token);
        assertThat(meters.counter("gateway.sign.ins", "result", "signed-in").count()).isPositive();
        assertThat(Browser.location(browser.signIn(person, "/again"))).as("signs in twice").isEqualTo("/again");
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(200);
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://evil.example", "//evil.example", "/%5Cevil.example", "javascript:alert(1)",
            "/a%0d%0aSet-Cookie:x", "%2F%2Fevil.example", "/%25zz"})
    void afterTheSignInNobodyIsSentToAnotherSite(String wanted) throws Exception {
        assertThat(Browser.location(browser().signIn(someone(), wanted))).isEqualTo("/");
    }

    @Test
    void aSignInThatWasStartedElsewhereDoesNotCount() throws Exception {
        Browser browser = browser();
        browser.get("/auth/sign-in");
        var refused = browser.get("/auth/callback/keycloak?code=vera~n~c&state=planted");
        assertThat(Browser.location(refused)).isEqualTo("/auth/failed");
        var page = browser.get("/auth/failed");
        assertThat(page.statusCode()).isEqualTo(401);
        assertThat(page.body()).contains("The sign-in did not finish", "Sign in again");
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(401);
        assertThat(Browser.location(browser.get("/auth/callback/keycloak?code=x&state=y"))).isEqualTo("/auth/failed");
    }

    @Test
    void withoutKeycloakTheSignInPageSaysSo() throws Exception {
        KEYCLOAK.mood = "broken";
        var answer = browser().call("GET", "/auth/sign-in", null, "Accept", "text/html");
        assertThat(answer.statusCode()).isEqualTo(503);
        assertThat(answer.body()).contains("<h1>Service Unavailable</h1>", "Sign-in is not available right now");
        assertThat(answer.headers().firstValue("Retry-After")).contains("10");
        assertThat(answer.headers().firstValue("Content-Security-Policy").orElseThrow()).contains("default-src 'none'");
    }

    // Forgery

    @Test
    void anotherSiteCannotChangeAnything() throws Exception {
        Browser browser = signedIn(someone());
        String forgery = browser.cookie("XSRF-TOKEN");
        assertThat(browser.call("POST", "/api/v1/things", "{}").statusCode()).as("no header").isEqualTo(403);
        var wrong = browser.call("POST", "/api/v1/things", "{}", "X-XSRF-TOKEN", UUID.randomUUID().toString());
        assertThat(wrong.statusCode()).isEqualTo(403);
        assertThat(wrong.body()).contains("anti-forgery");
        for (String origin : List.of("https://evil.example", "null")) {
            var foreign = browser.call("POST", "/api/v1/things", "{}", "X-XSRF-TOKEN", forgery, "Origin", origin);
            assertThat(foreign.statusCode()).isEqualTo(403);
            assertThat(foreign.body()).contains("another site");
        }
        assertThat(SEEN).isEmpty();
        assertThat(browser.call("POST", "/api/v1/things", "{}", "X-XSRF-TOKEN", forgery, "Origin", settings.origin())
                .statusCode()).isEqualTo(200);
        assertThat(browser.call("GET", "/api/v1/things", null, "Origin", "https://evil.example").statusCode())
                .as("reading sends nothing to another site's script").isEqualTo(200);
    }

    @Test
    void aCookieThatWeDidNotSignOpensNothing() throws Exception {
        Browser victim = signedIn(someone());
        String real = victim.cookie("session");
        String number = real.substring(0, real.lastIndexOf('.'));
        for (String forged : List.of(number, number + ".AAAA", UUID.randomUUID() + real.substring(real.lastIndexOf('.')))) {
            Browser thief = browser();
            thief.plant("session", forged);
            assertThat(thief.get("/api/v1/things").statusCode()).isEqualTo(401);
        }
        assertThat(SEEN).isEmpty();
    }

    @Test
    void whoeverReadsRedisLearnsNothingAndACopiedSessionIsWorthless() throws Exception {
        String person = someone();
        Browser victim = signedIn(person);
        Browser thief = signedIn(someone());
        victim.get("/api/v1/things");
        String token = SEEN.getLast().replaceAll(".*Bearer (\\S+) .*", "$1");
        String all = redis.keys("gateway:*").collectList().block().stream()
                .map(key -> key + " " + (key.contains(":sessions:") ? redis.opsForHash().entries(key).collectList().block()
                        : key.contains(":tokens:") ? redis.opsForValue().get(key).block() : ""))
                .reduce("", String::concat);
        assertThat(all).contains("gateway:sessions:", "gateway:tokens:").doesNotContain(person, token);

        String from = "gateway:sessions:" + victim.cookie("session").split("\\.")[0];
        String to = "gateway:sessions:" + thief.cookie("session").split("\\.")[0];
        assertThat(REDIS.execInContainer("redis-cli", "copy", from, to, "replace").getStdout()).contains("1");
        SEEN.clear();
        assertThat(thief.get("/api/v1/things").statusCode()).isEqualTo(401);
        assertThat(SEEN).isEmpty();
        assertThat(victim.get("/api/v1/things").statusCode()).isEqualTo(200);
    }

    // Renewal

    @Test
    void fiftyRequestsAtTheMomentOfRenewalCauseOneRenewal() throws Exception {
        for (int life : List.of(30, 2)) {
            KEYCLOAK.life = life;
            Browser browser = signedIn(someone());
            StubKeycloak.pause(life == 2 ? 2100 : 0);
            KEYCLOAK.life = 300;
            KEYCLOAK.delay = 400;
            KEYCLOAK.renewals.set(0);
            HttpRequest request = browser.request("GET", "/api/v1/things", null);
            var answers = Stream.generate(() -> browser.soon(request)).limit(50).toList();
            assertThat(answers.stream().map(answer -> answer.join().statusCode())).containsOnly(200);
            assertThat(KEYCLOAK.renewals).as("tokens that lasted %s seconds", life).hasValue(1);
            assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(200);
            assertThat(KEYCLOAK.renewals).hasValue(1);
        }
    }

    @Test
    void aBrowserThatHangsUpDoesNotLoseTheNewToken() throws Exception {
        KEYCLOAK.life = 2;
        Browser browser = signedIn(someone());
        StubKeycloak.pause(2100);
        KEYCLOAK.life = 300;
        KEYCLOAK.delay = 600;
        KEYCLOAK.renewals.set(0);
        var gone = browser.soon(browser.request("GET", "/api/v1/things", null));
        StubKeycloak.pause(200);
        gone.cancel(true);
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(200);
        assertThat(KEYCLOAK.renewals).hasValue(1);
    }

    @Test
    void aSwitchedOffAccountIsOutWithTheNextRenewal() throws Exception {
        String person = someone();
        KEYCLOAK.life = 30;
        Browser browser = signedIn(person);
        KEYCLOAK.end(person);
        var answer = browser.get("/api/v1/things");
        assertThat(answer.statusCode()).isEqualTo(401);
        assertThat(answer.body()).contains("Your sign-in has ended");
        assertThat(browser.get("/api/v1/things").body()).contains("Sign in first");
        assertThat(breakers.circuitBreaker("keycloak").getMetrics().getNumberOfFailedCalls()).isZero();
    }

    @Test
    void whileKeycloakIsDownASignInLastsAsLongAsItsToken() throws Exception {
        KEYCLOAK.life = 9;
        Browser browser = signedIn(someone());
        KEYCLOAK.mood = "broken";
        assertThat(browser.get("/api/v1/things").statusCode()).as("the token still works").isEqualTo(200);
        StubKeycloak.pause(4500);
        var answer = browser.get("/api/v1/things");
        assertThat(answer.statusCode()).isEqualTo(503);
        assertThat(answer.body()).contains("You stay signed in");
        assertThat(answer.headers().firstValue("Retry-After")).contains("10");
        KEYCLOAK.mood = "ok";
        assertThat(browser.get("/api/v1/things").statusCode()).as("nobody signs in again").isEqualTo(200);
    }

    @Test
    void aSilentKeycloakIsNotAskedForEver() throws Exception {
        KEYCLOAK.life = 2;
        Browser browser = signedIn(someone());
        StubKeycloak.pause(2100);
        KEYCLOAK.mood = "silent";
        long started = System.nanoTime();
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(503);
        assertThat((System.nanoTime() - started) / 1_000_000).isBetween(3500L, 7000L);
        KEYCLOAK.mood = "broken";
        for (int i = 0; i < 12; i++) {
            browser.get("/api/v1/things");
        }
        int asked = KEYCLOAK.renewals.get() + KEYCLOAK.forms.size();
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(503);
        assertThat(KEYCLOAK.renewals.get() + KEYCLOAK.forms.size()).as("the breaker is open").isEqualTo(asked);
    }

    // Signing out

    @Test
    void signingOutEndsEverythingAtOnce() throws Exception {
        Browser browser = signedIn(someone());
        String copy = browser.cookie("session");
        assertThat(browser.call("POST", "/auth/sign-out", "").statusCode()).as("another site cannot do it").isEqualTo(403);
        var answer = change(browser, "/auth/sign-out", "");
        assertThat(answer.statusCode()).isEqualTo(200);
        assertThat(answer.body()).isEqualTo("{\"signedOutEverywhere\":true}");
        assertThat(KEYCLOAK.signOuts).hasSize(1);
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(401);
        Browser thief = browser();
        thief.plant("session", copy);
        assertThat(thief.get("/api/v1/things").statusCode()).as("a copy of the cookie").isEqualTo(401);
    }

    @Test
    void aFormSignsOutTooAndKeycloakMayBeDown() throws Exception {
        Browser browser = signedIn(someone());
        var page = browser.call("GET", "/auth/sign-out", null, "Accept", "text/html");
        assertThat(page.body()).contains("<h1>Sign out?</h1>", browser.cookie("XSRF-TOKEN"));
        assertThat(page.headers().firstValue("Referrer-Policy")).as("the button names this site as its origin")
                .contains("same-origin");
        KEYCLOAK.mood = "broken";
        var out = browser.call("POST", "/auth/sign-out", "_csrf=" + browser.cookie("XSRF-TOKEN"), "Accept", "text/html",
                "Content-Type", "application/x-www-form-urlencoded");
        assertThat(out.body()).contains("<h1>You are signed out</h1>", "close the browser too", "/auth/sign-in");
        Browser second = browser();
        KEYCLOAK.mood = "ok";
        browser = signedIn(someone());
        browser.get("/auth/sign-out");
        out = browser.call("POST", "/auth/sign-out", "_csrf=" + browser.cookie("XSRF-TOKEN"), "Accept", "text/html",
                "Content-Type", "application/x-www-form-urlencoded");
        assertThat(out.body()).contains("You are signed out").doesNotContain("close the browser");
        second.get("/api/v1/me");
        second.signIn(someone(), "/");
        KEYCLOAK.mood = "broken";
        assertThat(change(second, "/auth/sign-out", "").body()).isEqualTo("{\"signedOutEverywhere\":false}");
        browser.get("/api/v1/me");
        assertThat(change(browser, "/auth/sign-out", "").statusCode()).as("signed out already").isEqualTo(200);
    }

    // Other systems

    @Test
    void aSystemSendsItsOwnTokenAndNeedsNoCookie() throws Exception {
        Browser client = browser();
        var answer = client.call("POST", "/api/v1/things", "{}", "Authorization", system("shop-1"), "Cookie", "a=b");
        assertThat(answer.statusCode()).isEqualTo(200);
        assertThat(SEEN.getLast()).contains("POST /v1/things token=Bearer ey", "cookie=null");
        assertThat(client.get("/api/v1/things").statusCode()).as("no session came out of it").isEqualTo(401);
        var screens = client.call("GET", "/", null, "Authorization", system("shop-1"));
        assertThat(screens.statusCode()).isEqualTo(403);

        String person = KEYCLOAK.access("vera", StubKeycloak.CLIENT, StubKeycloak.AUDIENCE, 300, StubKeycloak.KEY);
        for (String bad : List.of("nonsense", person,
                KEYCLOAK.access("s", "demo-shop", "another-api", 300, StubKeycloak.KEY),
                KEYCLOAK.access("s", "demo-shop", StubKeycloak.AUDIENCE, -300, StubKeycloak.KEY),
                KEYCLOAK.access("s", "demo-shop", StubKeycloak.AUDIENCE, 300, StubKeycloak.key()))) {
            var refused = client.call("GET", "/api/v1/things", null, "Authorization", "Bearer " + bad);
            assertThat(refused.statusCode()).isEqualTo(401);
            assertThat(refused.body()).contains("not valid");
        }
        assertThat(SEEN).hasSize(1);
    }

    // What the gateway protects the API from

    @Test
    void onlyTheRoutesOfTheProjectExist() throws Exception {
        Browser browser = signedIn(someone());
        for (String path : List.of("/api/metrics", "/api/actuator/env", "/api/health", "/api/v2/things")) {
            assertThat(browser.get(path).statusCode()).as(path).isEqualTo(404);
        }
        assertThat(SEEN).isEmpty();
    }

    @Test
    void callsAreLimitedPerPersonAndOthersAreNotAffected() throws Exception {
        Browser busy = signedIn(someone());
        HttpRequest list = busy.request("GET", "/api/v1/things", null);
        List<Integer> codes = new ArrayList<>();
        for (int round = 0; round < 3; round++) {
            Stream.generate(() -> busy.soon(list)).limit(50).toList()
                    .forEach(answer -> codes.add(answer.join().statusCode()));
        }
        assertThat(codes).as("60 at once and 20 more every second").containsOnly(200, 429);
        assertThat(codes.stream().filter(code -> code == 200).count()).isBetween(60L, 130L);
        assertThat(signedIn(someone()).get("/api/v1/things").statusCode()).isEqualTo(200);
        assertThat(browser().call("GET", "/api/v1/things", null, "Authorization", system("calm")).statusCode())
                .isEqualTo(200);
    }

    @Test
    void anAddressThatFloodsIsStoppedBeforeItsTokenIsLookedAt() {
        AddressLimitFilter strict = new AddressLimitFilter(context, 1, 2, 1);
        var answers = new ArrayList<Object>();
        for (String address : List.of("10.1.1.1", "10.1.1.1", "10.1.1.1", "10.1.1.1", "10.2.2.2")) {
            MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/v1/things")
                    .header("X-Forwarded-For", "6.6.6.6, " + address));
            strict.filter(exchange, next -> Mono.fromRunnable(() -> answers.add("passed " + address))).block();
            if (exchange.getResponse().getStatusCode() != null) {
                answers.add(exchange.getResponse().getStatusCode().value());
            }
        }
        assertThat(answers).startsWith("passed 10.1.1.1", "passed 10.1.1.1").contains(429)
                .endsWith("passed 10.2.2.2");
    }

    @Test
    void bigBodiesAreRefusedExceptFiles() throws Exception {
        Browser browser = signedIn(someone());
        assertThat(change(browser, "/api/v1/things", "x".repeat(270_000)).statusCode()).isEqualTo(413);
        assertThat(SEEN).isEmpty();
        assertThat(change(browser, "/api/v1/files", "x".repeat(270_000)).statusCode()).isEqualTo(200);
        delay = 1500;
        assertThat(change(browser, "/api/v1/files", "x").statusCode()).as("files may take longer").isEqualTo(200);
        HttpRequest endless = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/things"))
                .header("Authorization", system("s")).header("Accept", "application/json")
                .POST(BodyPublishers.fromPublisher(BodyPublishers.ofString("{}"))).build();
        assertThat(browser.soon(endless).get().statusCode()).as("a body of unknown size").isEqualTo(411);
    }

    @Test
    void readsAreRetriedAndChangesNever() throws Exception {
        Browser browser = signedIn(someone());
        code = 503;
        assertThat(browser.get("/api/v1/things/1").statusCode()).isEqualTo(503);
        assertThat(SEEN).hasSize(3);
        SEEN.clear();
        assertThat(change(browser, "/api/v1/things", "{}").statusCode()).isEqualTo(503);
        assertThat(SEEN).hasSize(1);
    }

    @Test
    void aSilentServiceGetsAPlannedAnswerAndThenARest() throws Exception {
        Browser browser = signedIn(someone());
        delay = 1500;
        var answer = change(browser, "/api/v1/things", "{}");
        assertThat(answer.statusCode()).isEqualTo(503);
        assertThat(answer.body()).contains("same Idempotency-Key");
        assertThat(answer.headers().firstValue("Retry-After")).contains("10");
        for (int i = 0; i < 9; i++) {
            change(browser, "/api/v1/things", "{}");
        }
        int asked = SEEN.size();
        long started = System.nanoTime();
        assertThat(browser.get("/api/v1/things/1").body()).contains("Try again");
        assertThat((System.nanoTime() - started) / 1_000_000).as("answers at once").isLessThan(500);
        assertThat(SEEN).hasSize(asked);
        delay = 0;
        assertThat(browser().call("GET", "/api/v1/things", null, "Authorization", system("s-2")).statusCode())
                .as("systems have a breaker of their own").isEqualTo(200);
    }

    @Test
    void tooManyAtOnceDoNotOpenTheBreaker() throws Exception {
        Browser browser = signedIn(someone());
        delay = 300;
        Bulkhead bulkhead = bulkheads.bulkhead("api");
        assertThat(bulkhead.getMetrics().getMaxAllowedConcurrentCalls()).isEqualTo(60);
        // Leaves room for five calls only, so that a slow machine sees too many at once as surely as a fast one.
        for (int i = 5; i < 60; i++) bulkhead.acquirePermission();
        try {
            HttpRequest request = browser.request("GET", "/api/v1/things", null);
            var answers = Stream.generate(() -> browser.soon(request)).limit(40).toList();
            assertThat(answers.stream().map(answer -> answer.join().statusCode())).contains(200, 503);
        } finally {
            for (int i = 5; i < 60; i++) bulkhead.releasePermission();
        }
        assertThat(breakers.circuitBreaker("api").getState().name()).isEqualTo("CLOSED");
    }

    @Test
    void withoutRedisTheDoorStaysShutAndNobodyIsSignedOut() throws Exception {
        Browser browser = signedIn(someone());
        REDIS.getDockerClient().pauseContainerCmd(REDIS.getContainerId()).exec();
        try {
            var answer = browser.get("/api/v1/things");
            assertThat(answer.statusCode()).isEqualTo(503);
            assertThat(answer.body()).contains("You stay signed in");
            assertThat(SEEN).isEmpty();
            assertThat(browser().call("GET", "/api/v1/things", null, "Authorization", system("s-3")).statusCode())
                    .as("systems go on, uncounted").isEqualTo(200);
            assertThat(browser.get("/").statusCode()).isEqualTo(200);
            waitForLimiter(0);
        } finally {
            REDIS.getDockerClient().unpauseContainerCmd(REDIS.getContainerId()).exec();
        }
        waitForLimiter(1);
        assertThat(browser.get("/api/v1/things").statusCode()).as("goes on where they were").isEqualTo(200);
    }

    private void waitForLimiter(int value) throws InterruptedException {
        for (int i = 0; i < 100 && meters.get("gateway.rate.limiter.up").gauge().value() != value; i++) {
            Thread.sleep(100);
        }
        assertThat(meters.get("gateway.rate.limiter.up").gauge().value()).isEqualTo(value);
    }

    @Test
    void healthMetricsAndLogsLeaveThroughTheirOwnDoors() throws Exception {
        Browser browser = browser();
        assertThat(browser.get("/actuator/health").body()).as("not on the public port").isEqualTo("the screens");
        assertThat(browser.get("http://localhost:" + managementPort + "/actuator/health/liveness").body()).contains("UP");
        assertThat(logExport.isRunning()).isTrue();
        org.slf4j.LoggerFactory.getLogger("test").warn("a line for the collector");
        waitFor(LOGS, "a line for the collector");
        waitFor(METRICS, "gateway.rate.limiter.up");
        waitFor(METRICS, "resilience4j.circuitbreaker.state");
    }

    private static void waitFor(List<String> arrived, String text) throws InterruptedException {
        for (int i = 0; i < 80 && arrived.stream().noneMatch(line -> line.contains(text)); i++) {
            Thread.sleep(100);
        }
        assertThat(arrived).anyMatch(line -> line.contains(text));
    }
}
