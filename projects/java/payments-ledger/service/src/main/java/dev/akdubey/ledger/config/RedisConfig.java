package dev.akdubey.ledger.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.idempotency.RedisIdempotencyCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Redis as the idempotency fast path ({@code redis} profile, switched on by REDIS_URL): completed responses are
 * cached so retries are answered without a database round trip. Only together with Postgres: with the in-memory
 * store the process map already is the fast path, and Redis entries could outlive a restarted in-memory ledger.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("redis & postgres")
public class RedisConfig {

    private static final Logger log = LoggerFactory.getLogger(RedisConfig.class);

    @Bean
    RedisIdempotencyCache redisIdempotencyCache(StringRedisTemplate redis, ObjectMapper mapper,
                                                LedgerProperties props) {
        log.info("Idempotent responses are cached in Redis under {}idem:*", props.redis().keyPrefix());
        return new RedisIdempotencyCache(redis, mapper, props.redis().keyPrefix());
    }
}
