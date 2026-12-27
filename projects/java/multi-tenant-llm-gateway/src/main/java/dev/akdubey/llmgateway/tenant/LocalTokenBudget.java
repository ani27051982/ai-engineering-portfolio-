package dev.akdubey.llmgateway.tenant;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Monthly token budget counted in this process (the default without Redis). It works like the Redis
 * counter: the estimate is reserved when the request is checked, so parallel requests cannot all
 * pass with the last tokens of a budget, and is corrected to the real count afterwards.
 *
 * <p>With Postgres on, a tenant's counter starts from the month's ledger total, so a restart does
 * not hand out the budget again. The counter is still this process's own: several replicas without
 * Redis do not see each other's requests until they restart. If the ledger cannot be read, the counter
 * starts from zero for now and asks again every {@link #SEED_RETRY}; the total it then gets leaves out
 * the requests that the counter has counted in the meantime.
 *
 * @author Animesh Kumar Dubey
 */
public class LocalTokenBudget implements TokenBudget {

    private static final Logger log = LoggerFactory.getLogger(LocalTokenBudget.class);

    /** Requests of a tenant wait for a read of the ledger, which takes seconds when the database is away. */
    static final Duration SEED_RETRY = Duration.ofSeconds(30);

    private final Clock clock;
    private final EarlierUsage seed;
    private final ConcurrentHashMap<Key, Counter> counters = new ConcurrentHashMap<>();

    public LocalTokenBudget(Clock clock, EarlierUsage seed) {
        this.clock = clock;
        this.seed = seed;
    }

    @Override
    public Reservation reserve(Tenant tenant, long estimatedTokens) {
        YearMonth period = currentPeriod();
        Counter counter = counter(tenant.id(), period);
        synchronized (counter) {
            if (counter.used(tenant.id(), period) + estimatedTokens > tenant.monthlyTokenBudget()) {
                return null;
            }
            counter.counted += estimatedTokens;
        }
        return new Reservation(tenant.id(), period, estimatedTokens, null);
    }

    @Override
    public void settle(Reservation reservation, long actualTokens) {
        YearMonth now = currentPeriod();
        if (now.equals(reservation.period())) {
            add(reservation.tenantId(), now, actualTokens - reservation.reservedTokens());
        } else {
            release(reservation);
            add(reservation.tenantId(), now, actualTokens);
        }
    }

    @Override
    public void release(Reservation reservation) {
        add(reservation.tenantId(), reservation.period(), -reservation.reservedTokens());
    }

    @Override
    public long used(String tenantId) {
        YearMonth period = currentPeriod();
        Counter counter = counter(tenantId, period);
        synchronized (counter) {
            return counter.used(tenantId, period);
        }
    }

    private void add(String tenantId, YearMonth period, long tokens) {
        Counter counter = counter(tenantId, period);
        synchronized (counter) {
            counter.counted += tokens;
        }
    }

    private Counter counter(String tenantId, YearMonth period) {
        Key key = new Key(tenantId, period);
        Counter existing = counters.get(key);
        if (existing != null) {
            return existing;
        }
        // Last month's counter may still get a release; anything older is finished.
        counters.keySet().removeIf(old -> old.period().isBefore(period.minusMonths(1)));
        return counters.computeIfAbsent(key, k -> new Counter(clock.instant()));
    }

    private YearMonth currentPeriod() {
        return YearMonth.now(clock.withZone(ZoneOffset.UTC));
    }

    private record Key(String tenantId, YearMonth period) {
    }

    /** Tokens of the month's requests that finished before {@code before}, in the ledger. */
    @FunctionalInterface
    public interface EarlierUsage {
        long tokensUsed(String tenantId, YearMonth period, Instant before);
    }

    /** Guarded by its own monitor. */
    private final class Counter {
        /** Everything this process counts finishes after this moment. */
        private final Instant since;
        private Instant nextSeedAttempt;
        private long counted;
        private long seeded;
        private boolean hasSeed;

        Counter(Instant since) {
            this.since = since;
            this.nextSeedAttempt = since;
        }

        /** A seed that cannot be read (database down) fails open like the Redis budget, and is tried again. */
        long used(String tenantId, YearMonth period) {
            if (!hasSeed && !clock.instant().isBefore(nextSeedAttempt)) {
                try {
                    seeded = seed.tokensUsed(tenantId, period, since);
                    hasSeed = true;
                } catch (RuntimeException e) {
                    nextSeedAttempt = clock.instant().plus(SEED_RETRY);
                    log.warn("token budget seed for {} not readable, counting from zero for now: {}", tenantId,
                            e.toString());
                }
            }
            return seeded + counted;
        }
    }
}
