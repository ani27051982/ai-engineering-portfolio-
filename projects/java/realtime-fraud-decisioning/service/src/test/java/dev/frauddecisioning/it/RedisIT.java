package dev.frauddecisioning.it;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;

import dev.frauddecisioning.features.FeatureSnapshot;
import dev.frauddecisioning.features.RedisFeatureStore;
import dev.frauddecisioning.idempotency.IdempotencyGuard;
import dev.frauddecisioning.idempotency.RedisIdempotencyGuard;
import java.time.Duration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Redis idempotency guard and feature store against a real Redis (REDIS_URL), under the prefix fraud:it-<run>:.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RedisIT {

    private final String prefix = "fraud:it-" + IntegrationSupport.runId() + ":";
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;

    @BeforeAll
    void connect() {
        factory = IntegrationSupport.redisConnectionFactory(System.getenv("REDIS_URL"));
        redis = new StringRedisTemplate(factory);
    }

    @AfterAll
    void cleanUp() {
        IntegrationSupport.deleteKeys(redis, prefix);
        factory.destroy();
    }

    @Test
    void setNxExClaimsAnIdOnceWithATtlAndReleaseFreesIt() {
        RedisIdempotencyGuard guard = new RedisIdempotencyGuard(redis, prefix, Duration.ofSeconds(90), "replica-a");
        RedisIdempotencyGuard other = new RedisIdempotencyGuard(redis, prefix, Duration.ofSeconds(90), "replica-b");

        assertThat(guard.claim("tx-1")).isEqualTo(IdempotencyGuard.Claim.NEW);
        assertThat(other.claim("tx-1")).isEqualTo(IdempotencyGuard.Claim.SEEN);
        assertThat(redis.opsForValue().get(prefix + "idem:tx-1")).isEqualTo("replica-a");
        assertThat(redis.getExpire(prefix + "idem:tx-1")).isBetween(1L, 90L);

        guard.release("tx-1");
        assertThat(other.claim("tx-1")).isEqualTo(IdempotencyGuard.Claim.NEW);
    }

    @Test
    void anUnreachableRedisAnswersUnknownInsteadOfFailingTheRequest() {
        LettuceConnectionFactory down = new LettuceConnectionFactory(new RedisStandaloneConfiguration("127.0.0.1", 1),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofMillis(300)).build());
        down.afterPropertiesSet();
        down.start();
        try {
            RedisIdempotencyGuard guard = new RedisIdempotencyGuard(new StringRedisTemplate(down), prefix,
                    Duration.ofSeconds(30), "replica-a");
            assertThat(guard.claim("tx-down")).isEqualTo(IdempotencyGuard.Claim.UNKNOWN);
            assertThat(guard.errorCount()).isEqualTo(1);
        } finally {
            down.destroy();
        }
    }

    @Test
    void featureStoreKeepsVelocityWindowsUnderItsPrefixWithATtl() {
        RedisFeatureStore store = new RedisFeatureStore(redis, prefix);
        store.record(tx("a", "acct-1", "10.00", "grocery", "US", "dev-a", T0));
        store.record(tx("b", "acct-1", "20.00", "grocery", "US", "dev-a", T0.plus(Duration.ofMinutes(30))));
        store.record(tx("c", "acct-1", "40.00", "grocery", "US", "dev-a", T0.minus(Duration.ofHours(30))));

        FeatureSnapshot snapshot = store.snapshot(
                tx("d", "acct-1", "5.00", "grocery", "GB", "dev-b", T0.plus(Duration.ofMinutes(45))));

        assertThat(snapshot.count1h()).isEqualTo(2);
        assertThat(snapshot.sum1h()).isEqualTo(30.0);
        assertThat(snapshot.count24h()).isEqualTo(2);
        assertThat(snapshot.deviceChange()).isTrue();
        assertThat(snapshot.countryMismatch()).isTrue();
        assertThat(redis.getExpire(prefix + "acct:acct-1:txns")).isPositive();
        assertThat(store.accountCount()).isEqualTo(1);

        store.clear();
        assertThat(store.accountCount()).isZero();
        assertThat(store.snapshot(tx("e", "acct-1", "1.00", T0))).isEqualTo(FeatureSnapshot.empty());
    }
}
