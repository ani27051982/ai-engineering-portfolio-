package dev.frauddecisioning.model;

import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.features.FeatureSnapshot;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Builds the model's named features from a transaction and its online feature snapshot.
 * Mirrors training/fraud_training/features.py; the parity test guards the arithmetic, and the
 * names here must match the exported feature_names.
 *
 * @author Animesh Kumar Dubey
 */
public final class FeatureVectorizer {

    private FeatureVectorizer() {
    }

    public static Map<String, Double> vectorize(Transaction tx, FeatureSnapshot snapshot) {
        Map<String, Double> f = new HashMap<>();
        int hour = tx.timestamp().atZone(ZoneOffset.UTC).getHour();
        f.put("log_amount", Math.log1p(tx.amount().doubleValue()));
        f.put("is_night", hour < 6 ? 1.0 : 0.0);
        f.put("device_change", snapshot.deviceChange() ? 1.0 : 0.0);
        f.put("country_mismatch", snapshot.countryMismatch() ? 1.0 : 0.0);
        f.put("txn_count_1h", (double) snapshot.count1h());
        f.put("txn_count_24h", (double) snapshot.count24h());
        f.put("log_amount_sum_1h", Math.log1p(snapshot.sum1h()));
        if (tx.merchantCategory() != null) {
            f.put("mcc_" + tx.merchantCategory().trim().toLowerCase(Locale.ROOT), 1.0);
        }
        return f;
    }
}
