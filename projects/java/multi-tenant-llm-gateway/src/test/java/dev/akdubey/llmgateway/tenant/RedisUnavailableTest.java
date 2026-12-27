package dev.akdubey.llmgateway.tenant;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.api.dto.ChatRequest;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import dev.akdubey.llmgateway.cache.CacheKey;
import dev.akdubey.llmgateway.cache.RedisResponseCache;
import dev.akdubey.llmgateway.cache.ResponseCache;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.SocketOptions;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/** What the gateway does when Redis cannot be reached (nothing listens on port 1).
 *
 * @author Animesh Kumar Dubey
 */
class RedisUnavailableTest {

    static LettuceConnectionFactory factory;
    static StringRedisTemplate redis;

    @BeforeAll
    static void unreachableRedis() {
        LettuceClientConfiguration client = LettuceClientConfiguration.builder()
                .commandTimeout(Duration.ofMillis(200))
                .clientOptions(ClientOptions.builder()
                        .socketOptions(SocketOptions.builder().connectTimeout(Duration.ofMillis(200)).build())
                        .build())
                .build();
        factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration("127.0.0.1", 1), client);
        factory.afterPropertiesSet();
        factory.start();
        redis = new StringRedisTemplate(factory);
    }

    @AfterAll
    static void close() {
        factory.destroy();
    }

    private final Tenant tenant = new Tenant("alpha", Set.of("fast"), 2, 100, Set.of());

    @Test
    void rateLimiterFallsBackToTheLocalBucket() {
        RedisRateLimiter limiter = new RedisRateLimiter(redis, "gw:test:");

        assertThat(limiter.tryAcquire(tenant)).isZero();
        assertThat(limiter.tryAcquire(tenant)).isZero();
        assertThat(limiter.tryAcquire(tenant)).isPositive(); // the local bucket still enforces 2 per minute
        assertThat(limiter.fallbacks()).isEqualTo(3);
    }

    @Test
    void tokenBudgetFailsOpenAndCountsIt() {
        RedisTokenBudget budget = new RedisTokenBudget(redis, "gw:test:", Clock.systemUTC(), (t, p) -> 0);

        TokenBudget.Reservation reservation = budget.reserve(tenant, 1_000);

        assertThat(reservation).isNotNull();
        assertThat(reservation.reservedTokens()).isZero();
        budget.settle(reservation, 1_000);
        assertThat(budget.failures()).isEqualTo(2);
    }

    @Test
    void usedTokensComeFromTheLedgerAsLongAsThatAnswers() {
        assertThat(new RedisTokenBudget(redis, "gw:test:", Clock.systemUTC(), (t, p) -> 500).used("alpha"))
                .isEqualTo(500);
        assertThat(new RedisTokenBudget(redis, "gw:test:", Clock.systemUTC(), (t, p) -> {
            throw new IllegalStateException("database down too");
        }).used("alpha")).isZero();
    }

    @Test
    void responseCacheBehavesAsAMiss() {
        RedisResponseCache cache = new RedisResponseCache(redis, new ObjectMapper(), "gw:test:", Duration.ofMinutes(5));
        CacheKey key = cache.current(ResponseCache.key("alpha",
                new ChatRequest("fast", List.of(ChatMessage.user("hello")), false, List.of())));

        cache.put(key, new ChatResponse("req_1", "fast", "echo", "echo-fast", "hi", false, List.of(), List.of(),
                List.of(), new ChatResponse.Usage(1, 1, 2)));

        assertThat(cache.get(key)).isEmpty();
        // One failed read of the generation; without it put and get do not go to Redis at all.
        assertThat(cache.errors()).isEqualTo(1);
    }
}
