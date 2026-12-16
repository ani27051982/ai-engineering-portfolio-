package dev.frauddecisioning.events;

import dev.frauddecisioning.features.FeatureStore;

/**
 * Rebuilds online feature state from the event log: clear the store, then re-apply every DECISION
 * event in order. Because features are windowed on event time, the rebuilt state equals the
 * state before the replay.
 */
public class ReplayService {

    public record ReplayResult(int eventsReplayed, long accountsRebuilt, double durationMs) {
    }

    private final EventLog eventLog;
    private final FeatureStore featureStore;

    public ReplayService(EventLog eventLog, FeatureStore featureStore) {
        this.eventLog = eventLog;
        this.featureStore = featureStore;
    }

    public synchronized ReplayResult replay() {
        long start = System.nanoTime();
        featureStore.clear();
        int replayed = 0;
        for (DecisionEvent event : eventLog.all()) {
            if (event.type() == DecisionEvent.Type.DECISION && event.transaction() != null) {
                featureStore.record(event.transaction());
                replayed++;
            }
        }
        double ms = (System.nanoTime() - start) / 1_000_000.0;
        return new ReplayResult(replayed, featureStore.accountCount(), Math.round(ms * 1000) / 1000.0);
    }
}
