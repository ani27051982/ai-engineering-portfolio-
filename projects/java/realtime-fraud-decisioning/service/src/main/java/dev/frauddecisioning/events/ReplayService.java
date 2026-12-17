package dev.frauddecisioning.events;

import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.store.DecisionStore;
import java.util.function.Consumer;

/**
 * Rebuilds online feature state from the system of record: clear the store, then re-apply every decided
 * transaction in recording order (the in-memory event log, or the Postgres decisions table streamed with a
 * cursor). Because features are windowed on event time, the rebuilt state equals the state before the replay.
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
        featureStore.clear();
        int[] replayed = {0};
        source.accept(tx -> {
            featureStore.record(tx);
            replayed[0]++;
        });
        double ms = (System.nanoTime() - start) / 1_000_000.0;
        return new ReplayResult(replayed[0], featureStore.accountCount(), Math.round(ms * 1000) / 1000.0);
    }
}
