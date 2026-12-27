package dev.frauddecisioning.it;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.features.AccountView;
import dev.frauddecisioning.features.FeatureSnapshot;
import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.features.FeatureStoreContract;
import dev.frauddecisioning.features.RedisFeatureStore;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/** The same feature store contract as in memory, against a real Redis (REDIS_URL), under a key prefix per test.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
class RedisFeatureStoreIT extends FeatureStoreContract {

    private final String prefix = "fraud:it-" + IntegrationSupport.runId() + ":";
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;

    @BeforeEach
    void connect() {
        factory = IntegrationSupport.redisConnectionFactory(System.getenv("REDIS_URL"));
        redis = new StringRedisTemplate(factory);
    }

    @AfterEach
    void cleanUp() {
        IntegrationSupport.deleteKeys(redis, prefix);
        factory.destroy();
    }

    @Override
    protected FeatureStore replica(Clock clock) {
        return new RedisFeatureStore(redis, prefix, clock);
    }

    @Test
    void everyKeyExpires() {
        FeatureStore store = replica(CLOCK);
        store.snapshotAndRecord(tx("t1", "a1", "10.00", T0));

        assertThat(redis.getExpire(prefix + "snap:t1")).isBetween(86_300L, 86_400L);
        assertThat(redis.getExpire(prefix + "acct:a1:txns")).isBetween(604_700L, 604_800L);
        assertThat(redis.getExpire(prefix + "acct:a1:profile")).isBetween(604_700L, 604_800L);

        store.clear();
        assertThat(IntegrationSupport.deleteKeys(redis, prefix)).as("clear leaves nothing behind").isZero();
    }

    @Test
    void anAccountThatHoldsAFutureTimestampFromAnEarlierVersionRecovers() {
        String future = Long.toString(T0.plus(Duration.ofDays(1_000)).toEpochMilli());
        redis.opsForZSet().add(prefix + "acct:a1:txns", "bad|1.00", Double.parseDouble(future));
        redis.opsForHash().putAll(prefix + "acct:a1:profile",
                Map.of("lastSeen", future, "lastDeviceId", "dev-x", "lastCountry", "US"));
        FeatureStore store = replica(CLOCK);

        assertThat(store.snapshotAndRecord(tx("t1", "a1", "10.00", T0))).isEqualTo(FeatureSnapshot.empty());
        assertThat(store.snapshotAndRecord(tx("t2", "a1", "10.00", T0.plusSeconds(1))).count1h()).isEqualTo(1);
        assertThat(store.describe("a1")).get().extracting(v -> v.transactionsRetained()).isEqualTo(2);
    }

    @Test
    void anEntryFromAnEarlierVersionWithTheAmountAsSentIsCountedOnce() {
        Map<String, String> asSent = Map.of("t1", "42.5", "t2", "42", "t3", "100", "t4", "0.05", "t5", "7.10",
                "t6", "8.0");
        asSent.forEach((id, amount) ->
                redis.opsForZSet().add(prefix + "acct:a1:txns", id + "|" + amount, T0.toEpochMilli()));
        redis.opsForHash().putAll(prefix + "acct:a1:profile", Map.of("lastSeen", Long.toString(T0.toEpochMilli()),
                "lastDeviceId", "dev-a", "lastCountry", "US"));
        FeatureStore store = replica(CLOCK);

        asSent.forEach((id, amount) -> store.record(tx(id, "a1", new BigDecimal(amount).setScale(2).toString(), T0)));
        store.record(tx("t1", "a1", "42.05", T0));

        assertThat(store.describe("a1")).get().satisfies(view -> {
            assertThat(view.transactionsRetained()).as("the six, and t1 with a really different amount").isEqualTo(7);
            assertThat(view.amountRetained()).isCloseTo(42.5 + 42 + 100 + 0.05 + 7.1 + 8 + 42.05, within(1e-9));
        });
    }

    @Test
    void anAccountThatLostOnlyItsProfileKeyIsStillCountedAndRecordingAgainRepairsIt() {
        FeatureStore store = replica(CLOCK);
        List<Transaction> burst = IntStream.range(0, 8).mapToObj(i ->
                tx("t" + i, "a1", "500.00", "electronics", "US", "dev-" + i, T0.plusSeconds(60L * i))).toList();
        burst.forEach(store::record);
        AccountView before = store.describe("a1").orElseThrow();

        redis.delete(prefix + "acct:a1:profile");
        assertThat(store.snapshotAndRecord(tx("late", "a1", "1.00", T0.plusSeconds(30))))
                .as("no last device to compare with, but the history counts")
                .isEqualTo(new FeatureSnapshot(1, 500.0, 1, 500.0, false, false, false));

        burst.forEach(store::record);
        assertThat(store.describe("a1")).get().satisfies(view -> {
            assertThat(view.lastDeviceId()).isEqualTo(before.lastDeviceId());
            assertThat(view.lastSeen()).isEqualTo(before.lastSeen());
            assertThat(view.transactionsRetained()).isEqualTo(9);
        });

        redis.delete(prefix + "acct:a1:profile");
        burst.forEach(store::record);
        assertThat(store.describe("a1")).get().extracting(AccountView::lastDeviceId).isEqualTo("dev-7");
        assertThat(redis.getExpire(prefix + "acct:a1:profile")).isBetween(604_700L, 604_800L);
    }

    @Test
    void droppingAFutureEntryOfAnEarlierVersionKeepsTheRestOfTheHistory() {
        FeatureStore store = replica(CLOCK);
        Instant now = CLOCK.instant();
        for (int i = 1; i <= 8; i++) {
            store.record(tx("t" + i, "a1", "500.00", now.minusSeconds(60L * i)));
        }
        long ahead = now.plus(Duration.ofMinutes(10)).toEpochMilli();
        redis.opsForZSet().add(prefix + "acct:a1:txns", "bad|1", ahead);
        redis.opsForHash().put(prefix + "acct:a1:profile", "lastSeen", Long.toString(ahead));

        FeatureSnapshot next = store.snapshotAndRecord(tx("t9", "a1", "500.00", now));

        assertThat(next.count1h()).isEqualTo(8);
        assertThat(next.firstSeen()).isFalse();
    }
}
