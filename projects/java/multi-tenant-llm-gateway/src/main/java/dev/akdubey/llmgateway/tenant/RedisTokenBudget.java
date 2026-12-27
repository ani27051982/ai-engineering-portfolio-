package dev.akdubey.llmgateway.tenant;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * Monthly token budget as one Redis counter per tenant and month. Reserving runs as a Lua script
 * ({@code redis/budget_reserve.lua}): check and increment are one atomic step, so two replicas
 * cannot both pass the check with the last tokens of a budget. The reservation is then corrected
 * to the real token count.
 *
 * <p>A missing counter (new month, or Redis lost its data) is seeded with {@code SET NX} from the
 * Postgres daily totals when Postgres is on, otherwise from zero. That holds for settling too: a
 * plain {@code INCRBY} on a missing counter would create one that holds only this request and never
 * expires, so {@code redis/budget_adjust.lua} changes an existing counter only.
 *
 * <p>Each reservation is also kept under its id next to the counter, and settling takes back what is
 * found there, not what this replica remembers. So a counter that was seeded again while requests were
 * in flight does not lose their estimates, and a reservation whose answer was lost (the command timed
 * out after Redis had run it) is not counted twice. If Redis fails, the request is
 * allowed (fail open) and counted: the spend is still in the Postgres ledger, and blocking every
 * tenant because a cache is down is the worse failure.
 *
 * @author Animesh Kumar Dubey
 */
public class RedisTokenBudget implements TokenBudget {

    private static final Logger log = LoggerFactory.getLogger(RedisTokenBudget.class);

    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> RESERVE =
            RedisScript.of(new ClassPathResource("redis/budget_reserve.lua"), List.class);

    private static final RedisScript<Long> ADJUST =
            RedisScript.of(new ClassPathResource("redis/budget_adjust.lua"), Long.class);

    private final StringRedisTemplate redis;
    private final String keyPrefix;
    private final Clock clock;
    private final Seed seed;
    private final AtomicLong failures = new AtomicLong();

    public RedisTokenBudget(StringRedisTemplate redis, String keyPrefix, Clock clock, Seed seed) {
        this.redis = redis;
        this.keyPrefix = keyPrefix;
        this.clock = clock;
        this.seed = seed;
    }

    public String key(String tenantId, YearMonth period) {
        return keyPrefix + "budget:{" + tenantId + "}:" + period;
    }

    @Override
    public Reservation reserve(Tenant tenant, long estimatedTokens) {
        YearMonth period = currentPeriod();
        String id = UUID.randomUUID().toString();
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                List<?> r = redis.execute(RESERVE, keys(tenant.id(), period), Long.toString(estimatedTokens),
                        Long.toString(tenant.monthlyTokenBudget()), id);
                long status = ((Number) r.get(0)).longValue();
                if (status == 1) {
                    return new Reservation(tenant.id(), period, estimatedTokens, id);
                }
                if (status == 0) {
                    return null;
                }
                seedCounter(tenant.id(), period);
            }
            throw new IllegalStateException("budget counter " + key(tenant.id(), period) + " could not be seeded");
        } catch (RuntimeException e) {
            failed("reserve", e);
            return new Reservation(tenant.id(), period, 0, id);
        }
    }

    @Override
    public void settle(Reservation reservation, long actualTokens) {
        YearMonth now = currentPeriod();
        if (!now.equals(reservation.period())) {
            release(reservation);
            settle(new Reservation(reservation.tenantId(), now, 0, reservation.id()), actualTokens);
            return;
        }
        try {
            if (!adjust(reservation, actualTokens)) {
                // The counter was lost, and the reservation with it: start again from the seed, which
                // does not hold this request yet (its usage event follows the answer).
                seedCounter(reservation.tenantId(), reservation.period());
                adjust(reservation, actualTokens);
            }
        } catch (RuntimeException e) {
            failed("settle", e);
        }
    }

    @Override
    public void release(Reservation reservation) {
        try {
            adjust(reservation, 0);
        } catch (RuntimeException e) {
            failed("release", e);
        }
    }

    @Override
    public long used(String tenantId) {
        YearMonth period = currentPeriod();
        try {
            String value = redis.opsForValue().get(key(tenantId, period));
            return value != null ? Long.parseLong(value) : seed.tokensUsed(tenantId, period);
        } catch (RuntimeException e) {
            failed("read", e);
            return seedOrZero(tenantId, period);
        }
    }

    public long failures() {
        return failures.get();
    }

    /** The counter, and the hash of the reservations it holds. */
    private List<String> keys(String tenantId, YearMonth period) {
        String counter = key(tenantId, period);
        return List.of(counter, counter + ":open");
    }

    /** Replaces what the counter holds for the reservation by {@code tokens}; false when there is no counter. */
    private boolean adjust(Reservation reservation, long tokens) {
        Long result = redis.execute(ADJUST, keys(reservation.tenantId(), reservation.period()), reservation.id(),
                Long.toString(tokens));
        return result != null && result == 1;
    }

    private void seedCounter(String tenantId, YearMonth period) {
        redis.opsForValue().setIfAbsent(key(tenantId, period), Long.toString(seed.tokensUsed(tenantId, period)),
                ttl(period));
    }

    /** What {@code /v1/usage} shows while Redis is down: the ledger's total when Postgres is on. */
    private long seedOrZero(String tenantId, YearMonth period) {
        try {
            return seed.tokensUsed(tenantId, period);
        } catch (RuntimeException e) {
            log.warn("token budget seed for {} not readable: {}", tenantId, e.toString());
            return 0;
        }
    }

    private YearMonth currentPeriod() {
        return YearMonth.now(clock.withZone(ZoneOffset.UTC));
    }

    /** Kept a week past the end of the month, then Redis drops it. */
    private Duration ttl(YearMonth period) {
        Instant end = period.plusMonths(1).atDay(1).atStartOfDay(ZoneOffset.UTC).toInstant();
        return Duration.between(Instant.now(clock), end).plusDays(7);
    }

    private void failed(String op, RuntimeException e) {
        if (failures.incrementAndGet() % 100 == 1) {
            log.warn("Redis token budget {} failed, failing open ({} failures): {}", op, failures.get(), e.toString());
        }
    }
}
