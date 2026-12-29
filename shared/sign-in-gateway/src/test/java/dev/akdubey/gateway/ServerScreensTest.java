// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

/** In front of a server that draws the screens itself and calls the API for the person, as Streamlit does. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = {"SCREENS_NEED_SESSION=true",
        "SCREENS_METHODS=GET,HEAD,PUT", "SCREENS_OWN_FORGERY_CHECK=/_stcore/**", "management.server.port=0",
        "OIDC_AUDIENCE=" + StubKeycloak.AUDIENCE, "OIDC_CLIENT_SECRET=secret", "PUBLIC_URL=http://localhost:8501",
        "SESSION_KEYS=" + Settings.LOCAL_KEY, "SESSION_MAX=3s", "TRUSTED_PROXIES=1"})
@DirtiesContext
class ServerScreensTest {
    private static final StubKeycloak KEYCLOAK = new StubKeycloak();
    private static final List<String> SEEN = new CopyOnWriteArrayList<>();
    private static final DisposableServer SCREENS = HttpServer.create().host("127.0.0.1").port(0)
            .route(routes -> routes
                    .ws("/_stcore/stream", (in, out) -> out.sendString(in.receive().asString().map(text -> "echo " + text)))
                    .put("/_stcore/upload/1", (request, response) -> response.status(204).send())
                    .get("/**", (request, response) -> {
                        SEEN.add(request.path() + " " + request.requestHeaders().get("Cookie"));
                        return response.sendString(Mono.just("a page"));
                    })).bindNow();
    @Value("${local.server.port}")
    private int port;
    @Value("${local.management.port}")
    private int insidePort;
    @Autowired
    private Settings settings;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        GatewayTest.REDIS.start();
        registry.add("SCREENS_URL", () -> "http://127.0.0.1:" + SCREENS.port());
        registry.add("API_URL", () -> "http://127.0.0.1:" + SCREENS.port());
        registry.add("OIDC_ISSUER_URI", KEYCLOAK::issuer);
        registry.add("REDIS_URL", () -> "redis://" + GatewayTest.REDIS.getHost() + ":"
                + GatewayTest.REDIS.getMappedPort(6379));
    }

    @BeforeEach
    void reset() {
        SEEN.clear();
    }

    @Test
    void theAddressBarLeadsToTheSignInAndBackToThePage() throws Exception {
        Browser browser = new Browser(port);
        assertThat(Browser.location(browser.get("/payments"))).isEqualTo("/auth/sign-in?returnTo=%2Fpayments");
        assertThat(browser.call("HEAD", "/payments", null).statusCode()).isEqualTo(401);
        assertThat(SEEN).isEmpty();
        assertThat(Browser.location(browser.signIn("vera", "/payments"))).isEqualTo("/payments");
        assertThat(browser.get("/payments").body()).isEqualTo("a page");
        assertThat(SEEN.getFirst()).as("this server calls the API with it").contains("session=" + browser.cookie("session"));
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(200);
        assertThat(SEEN.getLast()).isEqualTo("v1/things null");
    }

    @Test
    void theHealthChecksNeedNoSignInButOnlyOnThePortForTheInside() throws Exception {
        assertThat(new Browser(insidePort).get("/actuator/health/readiness").body()).contains("UP");
        assertThat(Browser.location(new Browser(port).get("/actuator/health/readiness"))).startsWith("/auth/sign-in");
        assertThat(SEEN).isEmpty();
    }

    @Test
    void aLoadBalancerGetsAnAnswerWithoutASession() throws Exception {
        Browser browser = new Browser(port);
        assertThat(browser.get("/auth/healthz").body()).isEqualTo("ok");
        assertThat(browser.cookie("session")).isNull();
    }

    private String talk(Browser browser, String origin) {
        CompletableFuture<String> heard = new CompletableFuture<>();
        WebSocket.Builder builder = HttpClient.newBuilder().cookieHandler(browser.jar).build().newWebSocketBuilder();
        if (origin != null) {
            builder.header("Origin", origin);
        }
        WebSocket socket = builder.buildAsync(URI.create("ws://localhost:" + port + "/_stcore/stream"),
                new WebSocket.Listener() {
                    @Override
                    public CompletionStage<?> onText(WebSocket from, CharSequence text, boolean last) {
                        heard.complete(text.toString());
                        return null;
                    }
                }).join();
        socket.sendText("hello", true);
        String answer = heard.orTimeout(5, TimeUnit.SECONDS).join();
        socket.abort();
        return answer;
    }

    @Test
    void aWebSocketWorksOnlyForOurOwnPageAndAfterTheSignIn() throws Exception {
        Browser browser = new Browser(port);
        assertThat(CompletableFuture.supplyAsync(() -> talk(new Browser(port), settings.origin())))
                .as("nobody is signed in").failsWithin(Duration.ofSeconds(5));
        browser.signIn("vera", "/");
        assertThat(talk(browser, settings.origin())).isEqualTo("echo hello");
        for (String origin : new String[] {null, "https://evil.example"}) {
            assertThat(CompletableFuture.supplyAsync(() -> talk(browser, origin)))
                    .failsWithin(Duration.ofSeconds(5)).withThrowableOfType(ExecutionException.class)
                    .withMessageContaining("WebSocketHandshakeException");
        }
    }

    @Test
    void theScreensServerChecksItsOwnUploads() throws Exception {
        Browser browser = new Browser(port);
        browser.signIn("vera", "/");
        assertThat(browser.call("PUT", "/_stcore/upload/1", "file", "Origin", settings.origin()).statusCode())
                .isEqualTo(204);
        assertThat(browser.call("PUT", "/_stcore/upload/1", "file", "Origin", "https://evil.example").statusCode())
                .isEqualTo(403);
        assertThat(browser.call("PUT", "/other", "file", "Origin", settings.origin()).statusCode()).isEqualTo(403);
    }

    @Test
    void nobodyStaysSignedInForLongerThanTheLimit() throws Exception {
        Browser browser = new Browser(port);
        browser.signIn("vera", "/");
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(200);
        StubKeycloak.pause(3100);
        assertThat(browser.get("/api/v1/things").statusCode()).isEqualTo(401);
    }
}
