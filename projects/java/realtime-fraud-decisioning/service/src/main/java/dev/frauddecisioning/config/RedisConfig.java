package dev.frauddecisioning.config;

import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.features.RedisFeatureStore;
import dev.frauddecisioning.idempotency.IdempotencyGuard;
import dev.frauddecisioning.idempotency.RedisIdempotencyGuard;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Redis for the online feature store and, together with Postgres, the idempotency fast path.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("redis")
public class RedisConfig {

    @Bean
    FeatureStore redisFeatureStore(StringRedisTemplate redis, FraudProperties props, Clock clock) {
        return new RedisFeatureStore(redis, props.redis().keyPrefix(), clock);
    }

    /**
     * Only with a durable store: a SEEN answer means "read the stored decision", which needs Postgres. With the
     * in-memory store, the process-local map is the idempotency store and Redis would add nothing but a hop.
     */
    @Bean
    @Profile("postgres")
    IdempotencyGuard redisIdempotencyGuard(StringRedisTemplate redis, FraudProperties props) {
        return new RedisIdempotencyGuard(redis, props.redis().keyPrefix(), props.idempotency().ttl(), hostName());
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }
}
