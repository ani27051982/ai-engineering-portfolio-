package dev.akdubey.llmgateway.tenant;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.List;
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
 * Postgres daily totals when Postgres is on, otherwise from zero. If Redis fails, the request is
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

    /** Source of the counter's starting value: tokens already used this month. */
    public interface Seed {
        long tokensUsed(String tenantId, YearMonth period);
    }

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
        String key = key(tenant.id(), period);
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                List<?> r = redis.execute(RESERVE, List.of(key), Long.toString(estimatedTokens),
                        Long.toString(tenant.monthlyTokenBudget()));
                long status = ((Number) r.get(0)).longValue();
                if (status == 1) {
                    return new Reservation(tenant.id(), period, estimatedTokens);
                }
                if (status == 0) {
                    return null;
                }
                redis.opsForValue().setIfAbsent(key, Long.toString(seed.tokensUsed(tenant.id(), period)),
                        ttl(period));
            }
            throw new IllegalStateException("budget counter " + key + " could not be seeded");
        } catch (RuntimeException e) {
            failed("reserve", e);
            return new Reservation(tenant.id(), period, 0);
        }
    }

    @Override
    public void settle(Reservation reservation, long actualTokens) {
        long delta = actualTokens - reservation.reservedTokens();
        if (delta == 0) {
            return;
        }
        try {
            redis.opsForValue().increment(key(reservation.tenantId(), reservation.period()), delta);
        } catch (RuntimeException e) {
            failed("settle", e);
        }
    }

    @Override
    public void release(Reservation reservation) {
        if (reservation.reservedTokens() == 0) {
            return;
        }
        try {
            redis.opsForValue().decrement(key(reservation.tenantId(), reservation.period()),
                    reservation.reservedTokens());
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
            return 0;
        }
    }

    public long failures() {
        return failures.get();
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
