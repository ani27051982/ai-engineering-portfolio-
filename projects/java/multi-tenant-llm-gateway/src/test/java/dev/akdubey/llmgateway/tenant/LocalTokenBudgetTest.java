package dev.akdubey.llmgateway.tenant;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The in-process token budget: reservations, the starting value from the ledger, and the turn of the month.
 *
 * @author Animesh Kumar Dubey
 */
class LocalTokenBudgetTest {

    private Instant now = Instant.parse("2026-12-31T23:59:59Z");
    private final Clock clock = new Clock() {
        @Override
        public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    };

    private static Tenant tenant(long budget) {
        return new Tenant("alpha", Set.of("fast"), 60, budget, Set.of());
    }

    @Test
    void parallelRequestsCannotAllReserveTheLastTokens() {
        LocalTokenBudget budget = new LocalTokenBudget(clock, (t, p, before) -> 0);

        TokenBudget.Reservation first = budget.reserve(tenant(40), 30);
        assertThat(first).isNotNull();
        assertThat(budget.reserve(tenant(40), 30)).isNull();

        budget.release(first);
        TokenBudget.Reservation second = budget.reserve(tenant(40), 30);
        budget.settle(second, 12);
        assertThat(budget.used("alpha")).isEqualTo(12);
    }

    @Test
    void counterStartsFromTheLedgerTotal() {
        LocalTokenBudget budget = new LocalTokenBudget(clock,
                (t, p, before) -> p.equals(YearMonth.of(2026, 12)) ? 190 : 0);

        assertThat(budget.used("alpha")).isEqualTo(190);
        assertThat(budget.reserve(tenant(200), 11)).isNull();
        assertThat(budget.reserve(tenant(200), 10)).isNotNull();
    }

    /** While the database is away the counter starts from zero; what it counts then reaches the ledger as well. */
    @Test
    void lateReadOfTheLedgerDoesNotCountThisProcessTwice() {
        now = Instant.parse("2026-12-15T10:00:00Z");
        AtomicBoolean down = new AtomicBoolean(true);
        Map<Instant, Long> ledger = new HashMap<>(Map.of(now.minusSeconds(60), 190L));
        LocalTokenBudget budget = new LocalTokenBudget(clock, (t, p, before) -> {
            if (down.get()) {
                throw new IllegalStateException("database down");
            }
            return ledger.entrySet().stream().filter(e -> e.getKey().isBefore(before))
                    .mapToLong(Map.Entry::getValue).sum();
        });

        budget.settle(budget.reserve(tenant(200), 11), 5);
        ledger.put(now, 5L); // written as soon as the database is back
        assertThat(budget.used("alpha")).isEqualTo(5);

        down.set(false);
        now = now.plus(LocalTokenBudget.SEED_RETRY);
        assertThat(budget.used("alpha")).isEqualTo(195);
        assertThat(budget.reserve(tenant(200), 6)).isNull();
    }

    /** Requests of the tenant wait for the read, which takes the whole connection timeout. */
    @Test
    void unreadableLedgerIsNotAskedAgainForEveryRequest() {
        now = Instant.parse("2026-12-15T10:00:00Z");
        AtomicInteger reads = new AtomicInteger();
        LocalTokenBudget budget = new LocalTokenBudget(clock, (t, p, before) -> {
            reads.incrementAndGet();
            throw new IllegalStateException("database down");
        });

        for (int i = 0; i < 5; i++) {
            budget.settle(budget.reserve(tenant(200), 11), 5);
        }
        assertThat(reads).hasValue(1);

        now = now.plus(LocalTokenBudget.SEED_RETRY);
        assertThat(budget.used("alpha")).isEqualTo(25);
        assertThat(reads).hasValue(2);
    }

    /** The ledger row carries the time the request finished, so the budget charges that month too. */
    @Test
    void requestThatCrossesTheMonthIsChargedToTheMonthItFinishesIn() {
        LocalTokenBudget budget = new LocalTokenBudget(clock, (t, p, before) -> 0);
        TokenBudget.Reservation reservation = budget.reserve(tenant(100), 30);
        TokenBudget.Reservation failing = budget.reserve(tenant(100), 30);

        now = Instant.parse("2027-01-01T00:00:01Z");
        budget.settle(reservation, 42);
        budget.release(failing);
        assertThat(budget.used("alpha")).isEqualTo(42);

        now = Instant.parse("2026-12-31T23:59:59Z");
        assertThat(budget.used("alpha")).isZero();
    }
}
