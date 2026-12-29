package dev.frauddecisioning.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import dev.frauddecisioning.config.PlatformEnvironmentPostProcessor;
import dev.frauddecisioning.support.TestRealm;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Postgres or Redis stops answering while the service runs, without closing its connections: the case of a lost host
 * or a cut network. Both are reached through a small TCP proxy that can swallow the traffic. DB_SOCKET_TIMEOUT is
 * lowered to 2 s here and DB_IDLE_IN_TRANSACTION_TIMEOUT to 3 s.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "DB_SOCKET_TIMEOUT=2", "DB_IDLE_IN_TRANSACTION_TIMEOUT=3s"})
@ActiveProfiles({"postgres", "redis"})
@DirtiesContext
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OutageIT {

    static final String RUN = IntegrationSupport.runId();
    static final String SCHEMA = "it_" + RUN;
    static final String PREFIX = "fraud:it-" + RUN + ":";
    static final FreezableProxy POSTGRES = new FreezableProxy(System.getenv("DATABASE_URL"), 5432);
    static final FreezableProxy REDIS = new FreezableProxy(System.getenv("REDIS_URL"), 6379);

    /** Forwards one TCP port; while frozen it swallows the traffic, and a connection that lost data ends afterwards. */
    static final class FreezableProxy {
        final String url;
        volatile boolean frozen;
        private final ServerSocket server;

        FreezableProxy(String target, int defaultPort) {
            if (target == null) {
                url = null;
                server = null;
                return;
            }
            URI uri = URI.create(target);
            int port = uri.getPort() > 0 ? uri.getPort() : defaultPort;
            try {
                server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            String user = uri.getRawUserInfo() == null ? "" : uri.getRawUserInfo() + "@";
            url = uri.getScheme() + "://" + user + "localhost:" + server.getLocalPort() + uri.getRawPath();
            Thread.ofVirtual().start(() -> {
                while (true) {
                    try {
                        Socket client = server.accept();
                        Socket upstream = new Socket(uri.getHost(), port);
                        Thread.ofVirtual().start(() -> pump(client, upstream));
                        Thread.ofVirtual().start(() -> pump(upstream, client));
                    } catch (IOException e) {
                        return;
                    }
                }
            });
        }

        private void pump(Socket from, Socket to) {
            try (from; to; InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                byte[] buffer = new byte[8192];
                boolean lostData = false;
                for (int n = in.read(buffer); n >= 0 && (frozen || !lostData); n = in.read(buffer)) {
                    if (frozen) {
                        lostData = true;
                    } else {
                        out.write(buffer, 0, n);
                    }
                }
            } catch (IOException e) {
                // The other direction closed the pair.
            }
        }
    }

    @DynamicPropertySource
    static void platform(DynamicPropertyRegistry r) {
        r.add("OIDC_ISSUER_URI", TestRealm.shared()::issuer);
        r.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
        PlatformEnvironmentPostProcessor.datasourceProperties(POSTGRES.url).forEach((k, v) -> r.add(k, () -> v));
        r.add("spring.datasource.url", () -> PlatformEnvironmentPostProcessor.datasourceProperties(POSTGRES.url)
                .get("spring.datasource.url") + "?currentSchema=" + SCHEMA);
        r.add("spring.flyway.schemas", () -> SCHEMA);
        PlatformEnvironmentPostProcessor.redisProperties(REDIS.url).forEach((k, v) -> r.add(k, () -> v));
        r.add("fraud.redis.key-prefix", () -> PREFIX);
    }

    @LocalServerPort
    private int port;
    @Autowired
    private StringRedisTemplate redis;
    @Autowired
    private DataSource dataSource;
    private final HttpClient http = HttpClient.newHttpClient();

    @AfterAll
    void cleanUp() throws IOException {
        POSTGRES.server.close();
        REDIS.server.close();
        var direct = IntegrationSupport.redisConnectionFactory(System.getenv("REDIS_URL"));
        IntegrationSupport.deleteKeys(new StringRedisTemplate(direct), PREFIX);
        direct.destroy();
        try (HikariDataSource ds = IntegrationSupport.dataSource(SCHEMA)) {
            IntegrationSupport.dropSchema(ds, SCHEMA);
        }
    }

    private HttpResponse<String> score(String id) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/transactions/score"))
                .timeout(Duration.ofSeconds(20)).header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + TestRealm.shared().person("till", "payment-switch"))
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"transactionId":"%s","accountId":"acct-%s","amount":42.50,"currency":"USD",
                         "merchantCategory":"grocery","country":"US","deviceId":"dev-a",
                         "timestamp":"2026-12-01T14:05:00Z"}""".formatted(id, id)))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private void refusedWhileFrozenAndDecidedAfterwards(FreezableProxy store, String id) throws Exception {
        assertThat(score(id + "-before").statusCode()).isEqualTo(200);
        store.frozen = true;
        long start = System.nanoTime();
        HttpResponse<String> refused;
        try {
            refused = score(id);
        } finally {
            store.frozen = false;
        }
        assertThat(refused.statusCode()).as(refused.body()).isEqualTo(503);
        assertThat(refused.headers().firstValue("Retry-After")).contains("1");
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(10));

        IntegrationSupport.await("the store to answer again", () -> {
            try {
                return score(id).statusCode() == 200;
            } catch (Exception e) {
                return false;
            }
        });
        assertThat(score(id).headers().firstValue("Idempotent-Replay")).contains("true");
    }

    @Test
    void aSilentPostgresIsA503WithinTheSocketTimeout() throws Exception {
        refusedWhileFrozenAndDecidedAfterwards(POSTGRES, "pg");
    }

    @Test
    void aSilentRedisIsA503() throws Exception {
        refusedWhileFrozenAndDecidedAfterwards(REDIS, "redis");
    }

    /** The other direction: a replica is lost in the middle of a transaction, which holds the lock of its account. */
    @Test
    void aTransactionLeftOpenByALostReplicaBlocksItsAccountOnlyForAWhile() throws Exception {
        Connection lost = dataSource.getConnection();
        lost.setAutoCommit(false);
        try (Statement statement = lost.createStatement()) {
            statement.execute("SELECT pg_advisory_xact_lock(1, hashtext('acct-lost'))");
        }
        assertThat(score("lost").statusCode()).isEqualTo(503);

        IntegrationSupport.await("the account to be decided again", () -> {
            try {
                return score("lost").statusCode() == 200;
            } catch (Exception e) {
                return false;
            }
        });
        assertThatThrownBy(lost::close).as("Postgres ended it").hasMessageContaining("idle-in-transaction timeout");
    }
}
