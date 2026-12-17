package dev.frauddecisioning.features;

import dev.frauddecisioning.decision.Transaction;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Redis backed feature store, active with the {@code redis} profile.
 *
 * <p>Keys live under a configurable prefix ({@code fraud:} by default, so {@code fraud:acct:<id>:txns} and
 * {@code fraud:acct:<id>:profile}); both keys of an account expire 7 days after its last transaction.
 * Per account it keeps a sorted set of {@code transactionId|amount} scored by event time in
 * millis, and a hash with the last device, country and timestamp. Snapshot and record are two
 * round trips and are not atomic across them; a Lua script would close that gap and is left as
 * a documented next step.
 *
 * @author Animesh Kumar Dubey
 */
public class RedisFeatureStore implements FeatureStore {

    private static final Duration KEY_TTL = Duration.ofDays(7);

    private final StringRedisTemplate redis;
    private final String accountPrefix;

    public RedisFeatureStore(StringRedisTemplate redis) {
        this(redis, "fraud:");
    }

    public RedisFeatureStore(StringRedisTemplate redis, String keyPrefix) {
        this.redis = redis;
        this.accountPrefix = keyPrefix + "acct:";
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
        String txKey = txKey(tx.accountId());
        String profileKey = profileKey(tx.accountId());
        long ts = tx.timestamp().toEpochMilli();
        redis.opsForZSet().add(txKey, tx.transactionId() + "|" + tx.amount().toPlainString(), ts);

        Object lastSeen = redis.opsForHash().get(profileKey, "lastSeen");
        long newest = ts;
        if (lastSeen == null || Long.parseLong(lastSeen.toString()) <= ts) {
            Map<String, String> profile = new HashMap<>();
            profile.put("lastDeviceId", tx.deviceId());
            profile.put("lastCountry", tx.country());
            profile.put("lastSeen", Long.toString(ts));
            redis.opsForHash().putAll(profileKey, profile);
        } else {
            newest = Long.parseLong(lastSeen.toString());
        }
        redis.opsForZSet().removeRangeByScore(txKey, Double.NEGATIVE_INFINITY, newest - LONG_WINDOW.toMillis());
        redis.expire(txKey, KEY_TTL);
        redis.expire(profileKey, KEY_TTL);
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
        try (Cursor<String> keys = redis.scan(ScanOptions.scanOptions().match(accountPrefix + "*").count(500).build())) {
            keys.forEachRemaining(redis::delete);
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
