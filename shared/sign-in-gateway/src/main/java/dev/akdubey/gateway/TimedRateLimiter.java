// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.support.ConfigurationService;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Mono;

/**
 * The limiter of Spring Cloud Gateway with a time limit of its own. When Redis does not answer in time, or its client
 * reports neither an answer nor an error, the request passes without being counted.
 */
class TimedRateLimiter extends RedisRateLimiter {
    private static final Logger LOG = LoggerFactory.getLogger(TimedRateLimiter.class);
    /** Counting must not slow the callers. Sessions need Redis, so the client itself waits longer. */
    static final Duration LONGEST = Duration.ofMillis(300);

    /** Takes the limits of each route from its settings. */
    TimedRateLimiter(ReactiveStringRedisTemplate redis, RedisScript<List<Long>> script, ConfigurationService settings) {
        super(redis, script, settings);
    }

    /** Has the same limits everywhere. */
    TimedRateLimiter(int rate, int burst) {
        super(rate, burst, 1);
    }

    @Override
    public Mono<Response> isAllowed(String routeId, String id) {
        return super.isAllowed(routeId, id).timeout(LONGEST, Mono.fromSupplier(() -> {
            LOG.warn("Redis neither answered nor failed, so a request passes without being counted");
            return new Response(true, Map.of());
        }));
    }
}
