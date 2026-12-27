// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.support.ConfigurationService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.ReactiveRedisConnection;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Who a rate limit counts for. The limits themselves are in application.yml and the counters are in
 * Redis, shared by all gateway replicas. While Redis is down requests pass, and an alert fires.
 */
@Configuration
public class RateLimitConfig {
    private static final Duration PING_LIMIT = Duration.ofSeconds(1);
    private final AtomicInteger up = new AtomicInteger(1);
    private final ReactiveStringRedisTemplate redis;

    public RateLimitConfig(ReactiveStringRedisTemplate redis, MeterRegistry meters) {
        this.redis = redis;
        Gauge.builder("gateway.rate.limiter.up", up, AtomicInteger::get)
                .description("1 while the shared rate limit counters can be reached").register(meters);
    }

    /** One bucket per person or system, however many tokens or tabs they have. */
    @Bean
    KeyResolver callerKey() {
        return exchange -> exchange.getPrincipal().map(caller -> "caller-" + caller.getName());
    }

    /** Takes the place of Spring Cloud Gateway's own limiter on every route. */
    @Bean
    TimedRateLimiter limiter(@Qualifier(RedisRateLimiter.REDIS_SCRIPT_NAME) RedisScript<List<Long>> script,
            ConfigurationService settings) {
        return new TimedRateLimiter(redis, script, settings);
    }

    static String addressOf(InetSocketAddress address) {
        return address == null ? "unknown" : address.getHostString();
    }

    @Scheduled(fixedDelayString = "${gateway.limiter-check:PT5S}")
    void checkRedis() {
        up.set(Boolean.TRUE.equals(redis.execute(ReactiveRedisConnection::ping).next().map(pong -> true)
                .timeout(PING_LIMIT).onErrorReturn(false).block()) ? 1 : 0);
    }
}
