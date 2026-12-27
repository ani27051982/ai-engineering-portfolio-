package dev.frauddecisioning.features;

import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.decision.TransactionConflictException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * Redis backed feature store, active with the {@code redis} profile.
 *
 * <p>Keys live under a configurable prefix ({@code fraud:} by default, so {@code fraud:acct:<id>:txns} and
 * {@code fraud:acct:<id>:profile}); both keys of an account expire 7 days after its last recording.
 * Per account it keeps a sorted set of {@code transactionId|amount} scored by event time in
 * millis, and a hash with the last device, country and timestamp. Snapshot and record run as one Lua script
 * ({@code redis/snapshot_and_record.lua}), so they are atomic across replicas. The snapshot of each transaction id
 * is kept under {@code fraud:snap:<transactionId>} for 24 hours, for a retry after a failed write.
 *
 * @author Animesh Kumar Dubey
 */
public class RedisFeatureStore implements FeatureStore {

    private static final Duration KEY_TTL = Duration.ofDays(7);
    private static final RedisScript<String> SNAPSHOT_AND_RECORD =
            RedisScript.of(new ClassPathResource("redis/snapshot_and_record.lua"), String.class);

    private final StringRedisTemplate redis;
    private final String accountPrefix;
    private final String snapshotPrefix;
    private final Clock clock;

    public RedisFeatureStore(StringRedisTemplate redis, String keyPrefix) {
        this(redis, keyPrefix, Clock.systemUTC());
    }

    public RedisFeatureStore(StringRedisTemplate redis, String keyPrefix, Clock clock) {
        this.redis = redis;
        this.accountPrefix = keyPrefix + "acct:";
        this.snapshotPrefix = keyPrefix + "snap:";
        this.clock = clock;
    }

    private String txKey(String accountId) {
        return accountPrefix + accountId + ":txns";
    }

    private String profileKey(String accountId) {
        return accountPrefix + accountId + ":profile";
    }

    @Override
    public FeatureSnapshot snapshot(Transaction tx) {
        Map<Object, Object> profile = redis.opsForHash().entries(profileKey(tx.accountId()));
        if (profile.isEmpty()) {
            return FeatureSnapshot.empty();
        }
        long now = tx.timestamp().toEpochMilli();
        long shortStart = now - SHORT_WINDOW.toMillis();
        long longStart = now - LONG_WINDOW.toMillis();
        Set<org.springframework.data.redis.core.ZSetOperations.TypedTuple<String>> members =
                redis.opsForZSet().rangeByScoreWithScores(txKey(tx.accountId()), longStart + 1, now);
        long count1h = 0;
        long count24h = 0;
        double sum1h = 0;
        double sum24h = 0;
        if (members != null) {
            for (var member : members) {
                double amount = parseAmount(member.getValue());
                count24h++;
                sum24h += amount;
                if (member.getScore() != null && member.getScore() > shortStart) {
                    count1h++;
                    sum1h += amount;
                }
            }
        }
        boolean deviceChange = !tx.deviceId().equals(profile.get("lastDeviceId"));
        boolean countryMismatch = !tx.country().equals(profile.get("lastCountry"));
        return new FeatureSnapshot(count1h, sum1h, count24h, sum24h, deviceChange, countryMismatch, false);
    }

    @Override
    public void record(Transaction tx) {
        run(tx, false);
    }

    @Override
    public FeatureSnapshot snapshotAndRecord(Transaction tx) {
        String[] f = run(tx, true).split(" ");
        return new FeatureSnapshot(Long.parseLong(f[0]), Double.parseDouble(f[1]), Long.parseLong(f[2]),
                Double.parseDouble(f[3]), "1".equals(f[4]), "1".equals(f[5]), "1".equals(f[6]));
    }

    private String run(Transaction tx, boolean withFeatures) {
        String result = redis.execute(SNAPSHOT_AND_RECORD,
                List.of(txKey(tx.accountId()), profileKey(tx.accountId()), snapshotPrefix + tx.transactionId()),
                withFeatures ? "1" : "0", tx.transactionId(), tx.amountText(),
                Long.toString(tx.timestamp().toEpochMilli()), tx.deviceId(), tx.country(), tx.fingerprint(),
                Long.toString(clock.instant().plus(MAX_CLOCK_SKEW).toEpochMilli()),
                Long.toString(SHORT_WINDOW.toMillis()), Long.toString(LONG_WINDOW.toMillis()),
                Long.toString(KEY_TTL.toSeconds()), Long.toString(SNAPSHOT_TTL.toSeconds()));
        if ("CONFLICT".equals(result)) {
            throw new TransactionConflictException(tx.transactionId());
        }
        return result;
    }

    @Override
    public Optional<AccountView> describe(String accountId) {
        Map<Object, Object> profile = redis.opsForHash().entries(profileKey(accountId));
        if (profile.isEmpty()) {
            return Optional.empty();
        }
        Set<String> members = redis.opsForZSet().range(txKey(accountId), 0, -1);
        double total = members == null ? 0 : members.stream().mapToDouble(RedisFeatureStore::parseAmount).sum();
        return Optional.of(new AccountView(
                accountId,
                members == null ? 0 : members.size(),
                total,
                (String) profile.get("lastDeviceId"),
                (String) profile.get("lastCountry"),
                Instant.ofEpochMilli(Long.parseLong((String) profile.get("lastSeen")))));
    }

    @Override
    public void clear() {
        for (String prefix : List.of(accountPrefix, snapshotPrefix)) {
            try (Cursor<String> keys = redis.scan(ScanOptions.scanOptions().match(prefix + "*").count(500).build())) {
                keys.forEachRemaining(redis::delete);
            }
        }
    }

    @Override
    public long accountCount() {
        long count = 0;
        try (Cursor<String> keys = redis.scan(ScanOptions.scanOptions().match(accountPrefix + "*:profile").count(500).build())) {
            while (keys.hasNext()) {
                keys.next();
                count++;
            }
        }
        return count;
    }

    private static double parseAmount(String member) {
        return Double.parseDouble(member.substring(member.lastIndexOf('|') + 1));
    }
}
