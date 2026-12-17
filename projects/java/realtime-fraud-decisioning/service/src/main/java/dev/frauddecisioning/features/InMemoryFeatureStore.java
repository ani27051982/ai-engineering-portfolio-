package dev.frauddecisioning.features;

import dev.frauddecisioning.decision.Transaction;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Default feature store: per account state guarded by the account's own lock, so accounts never
 * contend with each other. Entries older than the long window (relative to the newest event seen
 * for the account) are pruned on write.
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryFeatureStore implements FeatureStore {

    private final ConcurrentMap<String, AccountState> accounts = new ConcurrentHashMap<>();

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
        AccountState state = accounts.computeIfAbsent(tx.accountId(), id -> new AccountState());
        synchronized (state) {
            state.record(tx);
        }
    }

    @Override
    public FeatureSnapshot snapshotAndRecord(Transaction tx) {
        AccountState state = accounts.computeIfAbsent(tx.accountId(), id -> new AccountState());
        synchronized (state) {
            FeatureSnapshot snapshot = state.snapshot(tx);
            state.record(tx);
            return snapshot;
        }
    }

    @Override
    public Optional<AccountView> describe(String accountId) {
        AccountState state = accounts.get(accountId);
        if (state == null) {
            return Optional.empty();
        }
        synchronized (state) {
            double total = state.entries.stream().mapToDouble(Entry::amount).sum();
            return Optional.of(new AccountView(accountId, state.entries.size(), total,
                    state.lastDeviceId, state.lastCountry, state.lastSeen));
        }
    }

    @Override
    public void clear() {
        accounts.clear();
    }

    @Override
    public long accountCount() {
        return accounts.size();
    }

    private record Entry(Instant timestamp, double amount) {
    }

    private static final class AccountState {
        private final List<Entry> entries = new ArrayList<>();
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
            for (Entry e : entries) {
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
            entries.add(new Entry(tx.timestamp(), tx.amount().doubleValue()));
            if (lastSeen == null || !tx.timestamp().isBefore(lastSeen)) {
                lastSeen = tx.timestamp();
                lastDeviceId = tx.deviceId();
                lastCountry = tx.country();
            }
            Instant cutoff = lastSeen.minus(LONG_WINDOW);
            entries.removeIf(e -> !e.timestamp().isAfter(cutoff));
        }
    }
}
