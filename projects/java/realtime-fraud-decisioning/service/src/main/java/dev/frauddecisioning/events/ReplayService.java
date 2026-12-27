package dev.frauddecisioning.events;

import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.store.DecisionStore;
import java.util.function.Consumer;

/**
 * Rebuilds online feature state from the system of record: re-applies every decided transaction in recording order
 * (the in-memory event log, or the Postgres decisions table streamed with a cursor).
 *
 * <p>The store is not emptied first, because requests are scored meanwhile and would find every account new.
 * Recording is idempotent per transaction id and does not depend on the order of arrival, so what is there already
 * stays as it is, what is missing comes back, and a transaction decided meanwhile counts once. A replay that fails
 * half way has only added correct history and can simply run again; two replicas may replay at the same time.
 *
 * @author Animesh Kumar Dubey
 */
public class ReplayService {

    public record ReplayResult(int eventsReplayed, long accountsRebuilt, double durationMs) {
    }

    private final Consumer<Consumer<Transaction>> source;
    private final FeatureStore featureStore;

    public ReplayService(EventLog eventLog, FeatureStore featureStore) {
        this(consumer -> eventLog.forEach(event -> {
            if (event.type() == DecisionEvent.Type.DECISION && event.transaction() != null) {
                consumer.accept(event.transaction());
            }
        }), featureStore);
    }

    public ReplayService(DecisionStore store, FeatureStore featureStore) {
        this(store::forEachDecidedTransaction, featureStore);
    }

    private ReplayService(Consumer<Consumer<Transaction>> source, FeatureStore featureStore) {
        this.source = source;
        this.featureStore = featureStore;
    }

    public synchronized ReplayResult replay() {
        long start = System.nanoTime();
        int[] replayed = {0};
        source.accept(tx -> {
            featureStore.record(tx);
            replayed[0]++;
        });
        double ms = (System.nanoTime() - start) / 1_000_000.0;
        return new ReplayResult(replayed[0], featureStore.accountCount(), Math.round(ms * 1000) / 1000.0);
    }
}
