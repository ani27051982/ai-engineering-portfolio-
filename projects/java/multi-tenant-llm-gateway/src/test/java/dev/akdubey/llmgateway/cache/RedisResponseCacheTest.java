package dev.akdubey.llmgateway.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.api.dto.ChatRequest;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

/** The cache generation when Redis fails at the moment a document is ingested, over a map in place of Redis.
 *
 * @author Animesh Kumar Dubey
 */
class RedisResponseCacheTest {

    private final Map<String, String> store = new HashMap<>();
    private final AtomicBoolean incrementFails = new AtomicBoolean();
    /** While it is not at zero, a failing increment hangs like a command that runs into its timeout. */
    private volatile CountDownLatch hangingCalls = new CountDownLatch(0);
    private volatile long hangTimeoutMs;
    private RedisResponseCache cache;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void fakeRedis() {
        ValueOperations<String, String> ops = mock(ValueOperations.class);
        when(ops.get(anyString())).thenAnswer(i -> store.get(i.<String>getArgument(0)));
        when(ops.increment(anyString())).thenAnswer(i -> {
            if (incrementFails.get()) {
                hangingCalls.countDown();
                hangingCalls.await(hangTimeoutMs, TimeUnit.MILLISECONDS);
                throw new QueryTimeoutException("Redis command timed out");
            }
            return Long.parseLong(store.merge(i.getArgument(0), "1",
                    (a, b) -> Long.toString(Long.parseLong(a) + 1)));
        });
        Mockito.doAnswer(i -> store.put(i.getArgument(0), i.getArgument(1)))
                .when(ops).set(anyString(), anyString(), any(Duration.class));
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        when(redis.opsForValue()).thenReturn(ops);
        cache = new RedisResponseCache(redis, new ObjectMapper(), "gw:test:", Duration.ofMinutes(5));
    }

    private CacheKey key() {
        return cache.current(ResponseCache.key("alpha",
                new ChatRequest("fast", List.of(ChatMessage.user("hello")), false, List.of())));
    }

    private static ChatResponse answer(String content) {
        return new ChatResponse("req_1", "fast", "echo", "echo-fast", content, false, List.of(), List.of(), List.of(),
                new ChatResponse.Usage(1, 1, 2));
    }

    @Test
    void failedInvalidationIsMadeUpForBeforeTheCacheIsUsedAgain() {
        cache.put(key(), answer("before the ingest"));
        assertThat(cache.get(key())).isPresent();

        incrementFails.set(true);
        cache.invalidateTenant("alpha");
        assertThat(cache.get(key())).isEmpty(); // still failing: the cache is not used
        cache.put(key(), answer("not stored"));
        incrementFails.set(false);

        assertThat(cache.get(key())).isEmpty();
        cache.put(key(), answer("after the ingest"));
        assertThat(cache.get(key())).get().extracting(ChatResponse::content).isEqualTo("after the ingest");
        assertThat(store).containsEntry("gw:test:cache-gen:{alpha}", "1");
    }

    @Test
    void requestsDoNotWaitInLineWhileRedisHangsAfterAFailedInvalidation() {
        incrementFails.set(true);
        cache.invalidateTenant("alpha");

        hangTimeoutMs = 5_000;
        hangingCalls = new CountDownLatch(2); // released only when two calls are inside Redis at the same time
        CompletableFuture<CacheKey> first = CompletableFuture.supplyAsync(this::key);
        CompletableFuture<CacheKey> second = CompletableFuture.supplyAsync(this::key);

        assertThat(CompletableFuture.allOf(first, second)).succeedsWithin(Duration.ofSeconds(3));
        assertThat(first.join().generation()).isNull();
        assertThat(second.join().generation()).isNull();
    }

    @Test
    void answerStartedBeforeAnInvalidationIsNotServedAfterIt() {
        CacheKey started = key();
        cache.invalidateTenant("alpha");
        cache.put(started, answer("from the old documents"));

        assertThat(cache.get(key())).isEmpty();
    }
}
