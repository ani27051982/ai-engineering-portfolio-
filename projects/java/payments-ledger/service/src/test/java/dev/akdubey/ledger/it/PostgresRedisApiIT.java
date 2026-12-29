package dev.akdubey.ledger.it;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.ledger.config.PlatformEnvironmentPostProcessor;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.support.TestRealm;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;

/**
 * The whole service over HTTP on Postgres (DATABASE_URL) and Redis (REDIS_URL): twenty concurrent identical
 * payment requests create exactly one payment, a replay is served from Redis, the payment lifecycle and a
 * reconciliation run end to end with the trial balance still balanced. Runs in its own schema it_<run> and Redis
 * key prefix ledger-java:it-<run>:, both removed afterwards.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"postgres", "redis"})
@DirtiesContext
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresRedisApiIT {

    static final String RUN = IntegrationSupport.runId();
    static final String SCHEMA = "it_" + RUN;
    static final String REDIS_PREFIX = "ledger-java:it-" + RUN + ":";

    @DynamicPropertySource
    static void platform(DynamicPropertyRegistry r) {
        IntegrationSupport.jdbcProperties(SCHEMA).forEach((k, v) -> r.add(k, () -> v));
        r.add("OIDC_ISSUER_URI", TestRealm.shared()::issuer);
        r.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
        r.add("spring.flyway.schemas", () -> SCHEMA);
        r.add("spring.flyway.default-schema", () -> SCHEMA);
        PlatformEnvironmentPostProcessor.redisProperties(System.getenv("REDIS_URL")).forEach((k, v) -> r.add(k,
                () -> v));
        r.add("ledger.redis.key-prefix", () -> REDIS_PREFIX);
    }

    @LocalServerPort
    int port;
    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    StringRedisTemplate redis;
    @Autowired
    LedgerMetrics metrics;
    @Autowired
    dev.akdubey.ledger.outbox.OutboxRelay relay;
    Http http;

    @BeforeAll
    void merchants() {
        http = new Http(port);
        assertThat(http.post("/v1/merchants", "m-1",
                "{\"id\":\"blue-heron-books\",\"name\":\"Blue Heron Books\",\"fee_bps\":290,\"fee_fixed\":30}")
                .status()).isEqualTo(201);
    }

    @AfterAll
    void cleanUp() {
        relay.stop(); // no relay pass against the schema while it is dropped
        jdbc.execute("DROP SCHEMA IF EXISTS " + SCHEMA + " CASCADE");
        IntegrationSupport.deleteKeys(redis, REDIS_PREFIX);
    }

    /** Without a limit a connection that dies silently (a failover) would hold its request and pool slot forever. */
    @Test
    void aConnectionThatGoesSilentIsGivenUp() {
        assertThat(jdbc.<Integer>execute((ConnectionCallback<Integer>) c -> c.getNetworkTimeout()))
                .isEqualTo(120_000);
    }

    @Test
    void readinessCoversTheDatabaseAndHealthShowsRedisToo() {
        Http.Reply ready = http.get("/readyz");
        assertThat(ready.status()).isEqualTo(200);
        assertThat(ready.body()).contains("\"db\"").doesNotContain("\"redis\"");
        assertThat(http.get("/health").json().path("components").path("redis").path("status").asString())
                .isEqualTo("UP");
        Http.Reply stats = http.get("/v1/stats");
        assertThat(stats.json().path("backends").path("postgres").asBoolean()).isTrue();
        assertThat(stats.json().path("backends").path("redis").asBoolean()).isTrue();
    }

    @Test
    void twentyConcurrentIdenticalRequestsCreateExactlyOnePayment() throws Exception {
        long txBefore = jdbc.queryForObject("SELECT count(*) FROM ledger_transactions", Long.class);
        String body = "{\"merchant_id\":\"blue-heron-books\",\"amount\":4200,\"currency\":\"USD\","
                + "\"customer_ref\":\"burst\"}";
        int n = 20;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Http.Reply>> futures = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                return http.post("/v1/payments", "burst-" + RUN, body);
            }));
        }
        start.countDown();
        List<Http.Reply> replies = new ArrayList<>();
        for (Future<Http.Reply> f : futures) {
            replies.add(f.get());
        }
        pool.shutdown();

        List<Http.Reply> fresh = replies.stream().filter(r -> r.status() == 201 && !r.replayed()).toList();
        List<Http.Reply> replayed = replies.stream().filter(r -> r.status() == 201 && r.replayed()).toList();
        List<Http.Reply> busy = replies.stream().filter(r -> r.status() == 409).toList();
        assertThat(fresh).hasSize(1);
        assertThat(replayed.size() + busy.size()).isEqualTo(n - 1);
        busy.forEach(r -> assertThat(r.json().path("code").asString()).isEqualTo("request_in_progress"));
        replayed.forEach(r -> assertThat(r.body()).isEqualTo(fresh.get(0).body()));
        String id = fresh.get(0).json().path("id").asString();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payments WHERE customer_ref = 'burst'", Long.class))
                .isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM ledger_transactions", Long.class) - txBefore)
                .isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM ledger_transactions WHERE payment_id = ?", Long.class,
                id)).isEqualTo(1L);
    }

    @Test
    void aCompletedResponseIsReplayedFromRedis() {
        String body = "{\"merchant_id\":\"blue-heron-books\",\"amount\":900,\"currency\":\"GBP\"}";
        Http.Reply first = http.post("/v1/payments", "redis-" + RUN, body);
        assertThat(first.status()).isEqualTo(201);
        assertThat(redis.hasKey(REDIS_PREFIX + "idem:blue-heron-books:redis-" + RUN)).isTrue();
        double before = metrics.count("ledger.idempotent.replays", "source", "redis");
        Http.Reply again = http.post("/v1/payments", "redis-" + RUN,
                "{ \"currency\": \"GBP\", \"amount\": 900, \"merchant_id\": \"blue-heron-books\" }");
        assertThat(again.status()).isEqualTo(201);
        assertThat(again.replayed()).isTrue();
        assertThat(again.body()).isEqualTo(first.body());
        assertThat(metrics.count("ledger.idempotent.replays", "source", "redis")).isEqualTo(before + 1);
        // A different body under the same key is refused, even though the cache holds the key.
        Http.Reply reused = http.post("/v1/payments", "redis-" + RUN,
                "{\"merchant_id\":\"blue-heron-books\",\"amount\":901,\"currency\":\"GBP\"}");
        assertThat(reused.status()).isEqualTo(422);
        assertThat(reused.json().path("code").asString()).isEqualTo("idempotency_key_reused");
    }

    @Test
    void lifecycleAndReconciliationEndToEnd() {
        Http.Reply created = http.post("/v1/payments", "life-" + RUN,
                "{\"merchant_id\":\"blue-heron-books\",\"amount\":10000,\"currency\":\"EUR\"}");
        String id = created.json().path("id").asString();
        assertThat(created.json().path("state").asString()).isEqualTo("AUTHORIZED");
        Http.Reply captured = http.post("/v1/payments/" + id + "/capture", "cap-" + RUN, "{\"amount\":8000}");
        assertThat(captured.status()).isEqualTo(200);
        assertThat(captured.json().path("fee_amount").asLong()).isEqualTo(262); // 8000 * 2.9% = 232, + 30
        Http.Reply voided = http.post("/v1/payments/" + id + "/void", "void-" + RUN, "{}");
        assertThat(voided.status()).isEqualTo(409);
        assertThat(voided.json().path("from_state").asString()).isEqualTo("CAPTURED");
        assertThat(voided.json().path("to_state").asString()).isEqualTo("VOIDED");

        String ref = captured.json().path("processor_ref").asString();
        String csv = "processor_ref,payment_id,amount,currency,status,settled_at\n"
                + ref + "," + id + ",8000,EUR,SETTLED,2026-12-02T06:00:00Z\n";
        Http.Reply run = http.postCsv("/v1/reconciliations", "rec-" + RUN, csv);
        assertThat(run.status()).isEqualTo(201);
        assertThat(run.json().path("summary").path("matched").asInt()).isEqualTo(1);
        Http.Reply rerun = http.postCsv("/v1/reconciliations", "rec2-" + RUN, csv);
        assertThat(rerun.status()).isEqualTo(200);
        assertThat(rerun.json().path("id").asString()).isEqualTo(run.json().path("id").asString());
        assertThat(rerun.json().path("summary")).isEqualTo(run.json().path("summary"));
        JsonNode settled = http.get("/v1/payments/" + id).json();
        assertThat(settled.path("state").asString()).isEqualTo("SETTLED");
        settled.path("history").forEach(step -> assertThat(step.path("by").asString()).isEqualTo("tester"));
        assertThat(http.get("/v1/reconciliations").json().path("items").get(0).path("by").asString())
                .isEqualTo("tester");

        Http.Reply tb = http.get("/v1/ledger/trial-balance");
        assertThat(tb.json().path("balanced").asBoolean()).isTrue();
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM account_balances b
                  LEFT JOIN (SELECT account_id, sum(amount) FILTER (WHERE direction = 'DEBIT') AS d,
                                    sum(amount) FILTER (WHERE direction = 'CREDIT') AS c
                               FROM postings GROUP BY account_id) p ON p.account_id = b.account_id
                 WHERE b.debit_total <> coalesce(p.d, 0) OR b.credit_total <> coalesce(p.c, 0)""", Long.class))
                .isZero();
    }
}
