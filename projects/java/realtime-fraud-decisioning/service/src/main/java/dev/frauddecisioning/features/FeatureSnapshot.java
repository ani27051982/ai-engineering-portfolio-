package dev.frauddecisioning.features;

/**
 * Online features for one transaction, computed from the account's history strictly before it.
 * Windows are measured in event time (the transaction timestamp), which keeps replay deterministic.
 *
 * @param firstSeen true when the account has no history, in which case device and country flags are false
 *
 * @author Animesh Kumar Dubey
 */
public record FeatureSnapshot(
        long count1h,
        double sum1h,
        long count24h,
        double sum24h,
        boolean deviceChange,
        boolean countryMismatch,
        boolean firstSeen) {

    public static FeatureSnapshot empty() {
        return new FeatureSnapshot(0, 0.0, 0, 0.0, false, false, true);
    }
}
