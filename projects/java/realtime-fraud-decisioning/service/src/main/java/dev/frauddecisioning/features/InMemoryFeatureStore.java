package dev.frauddecisioning.features;

import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.decision.TransactionConflictException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Default feature store: per account state guarded by the account's own lock, so accounts never
 * contend with each other. Entries older than the long window (relative to the newest event seen
 * for the account) are pruned on write. The snapshot given to a transaction id is kept for its retries and dropped
 * after {@link FeatureStore#SNAPSHOT_TTL}.
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryFeatureStore implements FeatureStore {

    private final ConcurrentMap<String, AccountState> accounts = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Attempt> attempts = new ConcurrentHashMap<>();
    /** The attempts in expiry order; guarded by itself. */
    private final ArrayDeque<Attempt> expiry = new ArrayDeque<>();
    private final Clock clock;

    public InMemoryFeatureStore() {
        this(Clock.systemUTC());
    }

    public InMemoryFeatureStore(Clock clock) {
        this.clock = clock;
    }

    @Override
    public FeatureSnapshot snapshot(Transaction tx) {
        AccountState state = accounts.get(tx.accountId());
        if (state == null) {
            return FeatureSnapshot.empty();
        }
        synchronized (state) {
            return state.snapshot(tx);
        }
    }

    @Override
    public void record(Transaction tx) {
        if (tx.timestamp().isAfter(clock.instant().plus(MAX_CLOCK_SKEW))) {
            return;
        }
        AccountState state = accounts.computeIfAbsent(tx.accountId(), id -> new AccountState());
        synchronized (state) {
            state.record(tx);
        }
    }

    @Override
    public FeatureSnapshot snapshotAndRecord(Transaction tx) {
        AccountState state = accounts.computeIfAbsent(tx.accountId(), id -> new AccountState());
        synchronized (state) {
            FeatureSnapshot snapshot = firstSnapshot(tx, state);
            record(tx);
            return snapshot;
        }
    }

    /** The snapshot of the first attempt at this transaction id: the kept one, or a new one that is kept from now on. */
    private FeatureSnapshot firstSnapshot(Transaction tx, AccountState state) {
        Instant now = clock.instant();
        Attempt mine = new Attempt(tx.transactionId(), tx.fingerprint(), state.snapshot(tx), now.plus(SNAPSHOT_TTL));
        Attempt first = attempts.compute(tx.transactionId(),
                (id, kept) -> kept == null || !kept.expiresAt().isAfter(now) ? mine : kept);
        if (!first.fingerprint().equals(mine.fingerprint())) {
            throw new TransactionConflictException(tx.transactionId());
        }
        synchronized (expiry) {
            if (first == mine) {
                expiry.addLast(mine);
            }
            while (!expiry.isEmpty() && !expiry.peekFirst().expiresAt().isAfter(now)) {
                Attempt expired = expiry.removeFirst();
                attempts.computeIfPresent(expired.transactionId(), (id, kept) -> kept == expired ? null : kept);
            }
        }
        return first.snapshot();
    }

    /** How many transaction ids have a snapshot kept for a retry. */
    int snapshotsKept() {
        return attempts.size();
    }

    @Override
    public Optional<AccountView> describe(String accountId) {
        AccountState state = accounts.get(accountId);
        if (state == null) {
            return Optional.empty();
        }
        synchronized (state) {
            if (state.lastSeen == null) {
                return Optional.empty();
            }
            double total = state.entries.values().stream().mapToDouble(Entry::amount).sum();
            return Optional.of(new AccountView(accountId, state.entries.size(), total,
                    state.lastDeviceId, state.lastCountry, state.lastSeen));
        }
    }

    @Override
    public void clear() {
        accounts.clear();
        synchronized (expiry) {
            attempts.clear();
            expiry.clear();
        }
    }

    @Override
    public long accountCount() {
        return accounts.keySet().stream().filter(id -> describe(id).isPresent()).count();
    }

    private record Attempt(String transactionId, String fingerprint, FeatureSnapshot snapshot, Instant expiresAt) {
    }

    private record Entry(Instant timestamp, double amount) {
    }

    private static final class AccountState {
        private final Map<String, Entry> entries = new LinkedHashMap<>();
        private String lastDeviceId;
        private String lastCountry;
        private Instant lastSeen;

        FeatureSnapshot snapshot(Transaction tx) {
            if (lastSeen == null) {
                return FeatureSnapshot.empty();
            }
            Instant now = tx.timestamp();
            Instant shortStart = now.minus(SHORT_WINDOW);
            Instant longStart = now.minus(LONG_WINDOW);
            long count1h = 0;
            long count24h = 0;
            double sum1h = 0;
            double sum24h = 0;
            for (Entry e : entries.values()) {
                if (e.timestamp().isAfter(now)) {
                    continue;
                }
                if (e.timestamp().isAfter(longStart)) {
                    count24h++;
                    sum24h += e.amount();
                    if (e.timestamp().isAfter(shortStart)) {
                        count1h++;
                        sum1h += e.amount();
                    }
                }
            }
            boolean deviceChange = !Objects.equals(lastDeviceId, tx.deviceId());
            boolean countryMismatch = !Objects.equals(lastCountry, tx.country());
            return new FeatureSnapshot(count1h, sum1h, count24h, sum24h, deviceChange, countryMismatch, false);
        }

        void record(Transaction tx) {
            Entry entry = new Entry(tx.timestamp(), tx.amount().doubleValue());
            if (entries.putIfAbsent(tx.transactionId(), entry) != null) {
                return;
            }
            if (lastSeen == null || !tx.timestamp().isBefore(lastSeen)) {
                lastSeen = tx.timestamp();
                lastDeviceId = tx.deviceId();
                lastCountry = tx.country();
            }
            Instant cutoff = lastSeen.minus(LONG_WINDOW);
            entries.values().removeIf(e -> !e.timestamp().isAfter(cutoff));
        }
    }
}
