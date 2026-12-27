package dev.akdubey.llmgateway.integration;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.llmgateway.config.StoreProfiles;
import dev.akdubey.llmgateway.tenant.RedisTokenBudget;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TokenBudget;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * Two gateway instances, like two replicas behind a load balancer, sharing one Redis. Each run
 * uses its own key prefix under {@code gw:it:}, and deletes its keys at the end (by prefix, never
 * FLUSHDB, so other users of the database index are not affected).
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RedisIntegrationTest {

    private final String prefix = "gw:it:" + GatewayInstance.suffix() + ":";
    private GatewayInstance a;
    private GatewayInstance b;
    private StringRedisTemplate redis;

    @BeforeAll
    void start() {
        Map<String, Object> props = redisProperties(prefix);
        a = GatewayInstance.start(List.of("test", "redis"), props);
        b = GatewayInstance.start(List.of("test", "redis"), props);
        redis = a.bean(StringRedisTemplate.class);
    }

    @AfterAll
    void stop() {
        if (redis != null) {
            List<String> keys = keys();
            if (!keys.isEmpty()) {
                redis.delete(keys);
            }
        }
        if (a != null) {
            a.close();
        }
        if (b != null) {
            b.close();
        }
    }

    static Map<String, Object> redisProperties(String prefix) {
        Map<String, Object> derived = StoreProfiles.redisProperties(System.getenv("REDIS_URL"));
        Map<String, Object> props = new LinkedHashMap<>();
        derived.forEach((k, v) -> props.put(k.replace("gateway.derived.redis.", "spring.data.redis."), v));
        props.remove("spring.data.redis.ssl");
        props.put("spring.data.redis.ssl.enabled", derived.getOrDefault("gateway.derived.redis.ssl", false));
        props.put("gateway.redis.key-prefix", prefix);
        return props;
    }

    private List<String> keys() {
        List<String> keys = new ArrayList<>();
        try (Cursor<String> c = redis.scan(ScanOptions.scanOptions().match(prefix + "*").count(500).build())) {
            c.forEachRemaining(keys::add);
        }
        return keys;
    }

    @Test
    void perMinuteQuotaIsSharedByBothInstances() {
        // "limited" allows 2 requests per minute in total, not 2 per instance.
        var first = a.chat("limited-test-key", "shared quota one");
        var second = b.chat("limited-test-key", "shared quota two");
        var third = a.chat("limited-test-key", "shared quota three");
        var fourth = b.chat("limited-test-key", "shared quota four");

        assertThat(List.of(first.status(), second.status(), third.status(), fourth.status()))
                .containsExactly(200, 200, 429, 429);
        assertThat(third.body().get("error").asText()).isEqualTo("rate_limited");
        assertThat(Long.parseLong(fourth.raw().headers().firstValue("Retry-After").orElseThrow())).isPositive();
        assertThat(redis.getExpire(prefix + "rl:{limited}")).isPositive();
    }

    @Test
    void monthlyTokenBudgetIsSharedByBothInstances() {
        // "tiny" has a 40 token budget; the first request on A uses most of it.
        var first = a.chat("tiny-test-key", "this prompt uses up most of the forty token budget in one go");
        assertThat(first.status()).isEqualTo(200);
        long used = first.body().at("/usage/totalTokens").asLong();
        assertThat(used).isGreaterThan(20);

        var second = b.chat("tiny-test-key", "and this one should be rejected");
        assertThat(second.status()).isEqualTo(429);
        assertThat(second.body().get("error").asText()).isEqualTo("token_budget_exceeded");

        Set<String> budgetKeys = Set.copyOf(keys().stream().filter(k -> k.contains("budget:{tiny}")).toList());
        assertThat(budgetKeys).hasSize(1);
        String key = budgetKeys.iterator().next();
        assertThat(Long.parseLong(redis.opsForValue().get(key))).isEqualTo(used);
        assertThat(redis.getExpire(key)).isPositive();
    }

    @Test
    void responseCachedOnOneInstanceIsServedByTheOther() {
        var miss = a.chat("beta-test-key", "Shared cache question about refunds");
        var hit = b.chat("beta-test-key", "  shared CACHE question about refunds ");
        assertThat(miss.body().get("cached").asBoolean()).isFalse();
        assertThat(hit.body().get("cached").asBoolean()).isTrue();
        assertThat(hit.body().get("content").asText()).isEqualTo(miss.body().get("content").asText());
        assertThat(hit.body().at("/usage/totalTokens").asLong()).isZero();

        List<String> entries = keys().stream().filter(k -> k.startsWith(prefix + "cache:{beta}:")).toList();
        assertThat(entries).hasSize(1);
        long ttl = redis.getExpire(entries.get(0));
        assertThat(ttl).isPositive().isLessThanOrEqualTo(300);
    }

    @Test
    void ingestOnOneInstanceInvalidatesTheCacheForBoth() {
        var before = a.chat("alpha-test-key", "What does the shared glossary say?");
        assertThat(b.chat("alpha-test-key", "What does the shared glossary say?").body().get("cached").asBoolean())
                .isTrue();

        assertThat(b.post("/v1/tenants/alpha/documents", "X-Api-Key", "alpha-test-key",
                Map.of("documentId", "glossary", "text", "Glossary: a replica is one running gateway instance."))
                .status()).isEqualTo(201);

        var after = a.chat("alpha-test-key", "What does the shared glossary say?");
        assertThat(before.body().get("cached").asBoolean()).isFalse();
        assertThat(after.body().get("cached").asBoolean()).isFalse();
        assertThat(redis.opsForValue().get(prefix + "cache-gen:{alpha}")).isEqualTo("1");
    }

    private RedisTokenBudget budget(Clock clock, long ledgerTotal) {
        return new RedisTokenBudget(redis, prefix, clock, (tenant, period) -> ledgerTotal);
    }

    private static Tenant tenant(String id, long monthlyTokenBudget) {
        return new Tenant(id, Set.of("fast"), 60, monthlyTokenBudget, Set.of());
    }

    @Test
    void parallelReservationsOnTwoReplicasNeverExceedTheBudget() throws Exception {
        Tenant shared = tenant("parallel", 1_000);
        List<RedisTokenBudget> replicas = List.of(budget(Clock.systemUTC(), 0), budget(Clock.systemUTC(), 0));
        AtomicInteger granted = new AtomicInteger();
        try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
            for (int i = 0; i < 200; i++) {
                RedisTokenBudget replica = replicas.get(i % 2);
                pool.submit(() -> {
                    if (replica.reserve(shared, 10) != null) {
                        granted.incrementAndGet();
                    }
                });
            }
        }
        assertThat(granted).hasValue(100);
        assertThat(replicas.get(0).used("parallel")).isEqualTo(1_000);
        assertThat(replicas.get(0).failures() + replicas.get(1).failures()).isZero();
    }

    /** Redis loses its data while a request is in flight: the month's usage must not be forgotten. */
    @Test
    void counterLostDuringARequestIsSeededAgainFromTheLedger() {
        Tenant tenant = tenant("lost", 200_000);
        RedisTokenBudget budget = budget(Clock.systemUTC(), 190_000);
        TokenBudget.Reservation reservation = budget.reserve(tenant, 100);
        TokenBudget.Reservation failing = budget.reserve(tenant, 100);
        String key = budget.key("lost", reservation.period());
        assertThat(redis.opsForValue().get(key)).isEqualTo("190200");

        redis.delete(key);
        budget.release(failing);
        assertThat(redis.hasKey(key)).isFalse();
        budget.settle(reservation, 1_500);

        assertThat(redis.opsForValue().get(key)).isEqualTo("191500");
        assertThat(redis.getExpire(key)).isPositive();
        assertThat(budget.reserve(tenant, 10_001)).isNull();
    }

    /** After the loss the counter is seeded again; it never held the estimates of the requests still in flight. */
    @Test
    void everyRequestInFlightWhenTheCounterIsLostIsCountedInFull() {
        Tenant tenant = tenant("inflight", 200_000);
        RedisTokenBudget budget = budget(Clock.systemUTC(), 150_000);
        TokenBudget.Reservation first = budget.reserve(tenant, 10);
        TokenBudget.Reservation failing = budget.reserve(tenant, 40_000);
        TokenBudget.Reservation third = budget.reserve(tenant, 500);
        String key = budget.key("inflight", first.period());
        assertThat(redis.getExpire(key + ":open")).isPositive();

        redis.delete(key); // only the counter: what is left of the reservations must not be used either
        budget.settle(first, 20);
        budget.release(failing);
        budget.settle(third, 700);

        assertThat(budget.used("inflight")).isEqualTo(150_720);
        assertThat(redis.hasKey(key + ":open")).isFalse();
    }

    /** The reserve script ran, but its answer came after the client's timeout. */
    @Test
    void reservationWhoseAnswerWasLostIsNotCountedTwice() {
        AtomicInteger calls = new AtomicInteger();
        StringRedisTemplate slow = Mockito.spy(redis);
        Mockito.doAnswer(i -> {
            Object answer = i.callRealMethod();
            if (calls.incrementAndGet() % 3 == 2) { // 1: no counter yet, 2: reserved, 3: settled or released
                throw new QueryTimeoutException("Redis command timed out");
            }
            return answer;
        }).when(slow).execute(ArgumentMatchers.<RedisScript<Object>>any(), ArgumentMatchers.<String>anyList(),
                ArgumentMatchers.any(Object[].class));

        for (String id : List.of("lostanswer1", "lostanswer2")) {
            RedisTokenBudget budget = new RedisTokenBudget(slow, prefix, Clock.systemUTC(), (t, p) -> 1_000);
            TokenBudget.Reservation reservation = budget.reserve(tenant(id, 200_000), 300);
            assertThat(budget.failures()).isEqualTo(1);
            assertThat(redis.opsForValue().get(budget.key(id, reservation.period()))).isEqualTo("1300");
            if (id.endsWith("1")) {
                budget.settle(reservation, 320);
                assertThat(budget.used(id)).isEqualTo(1_320);
            } else {
                budget.release(reservation);
                assertThat(budget.used(id)).isEqualTo(1_000);
            }
        }
    }

    @Test
    void requestThatCrossesTheMonthIsChargedToTheMonthItFinishesIn() {
        Instant[] now = {Instant.now().plus(Duration.ofDays(40))};
        now[0] = YearMonth.from(now[0].atZone(ZoneOffset.UTC)).atEndOfMonth().atTime(23, 59, 59).toInstant(ZoneOffset.UTC);
        Clock clock = Mockito.mock(Clock.class);
        Mockito.when(clock.withZone(ZoneOffset.UTC)).thenReturn(clock);
        Mockito.when(clock.getZone()).thenReturn(ZoneOffset.UTC);
        Mockito.when(clock.instant()).thenAnswer(i -> now[0]);
        RedisTokenBudget budget = budget(clock, 0);
        TokenBudget.Reservation reservation = budget.reserve(tenant("crossing", 1_000), 30);

        now[0] = now[0].plusSeconds(2);
        budget.settle(reservation, 42);

        assertThat(budget.used("crossing")).isEqualTo(42);
        assertThat(redis.opsForValue().get(budget.key("crossing", reservation.period()))).isEqualTo("0");
        assertThat(redis.getExpire(budget.key("crossing", reservation.period().plusMonths(1)))).isPositive();
    }
}
