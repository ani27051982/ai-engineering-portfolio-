package dev.frauddecisioning.model;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Scores with the exported logistic regression: sigmoid(intercept + sum(coef * (x - mean) / std)).
 * Pure arithmetic over a few arrays, so it allocates little and needs no ML runtime on the JVM.
 *
 * @author Animesh Kumar Dubey
 */
public class LogisticModelScorer implements ModelScorer {

    /** Contributions (in log odds) below this are not reported as reasons. */
    private static final double REASON_MIN_CONTRIBUTION = 0.25;
    private static final int MAX_REASONS = 3;

    private final FraudModel model;

    public LogisticModelScorer(FraudModel model) {
        this.model = model.validate();
    }

    public FraudModel model() {
        return model;
    }

    @Override
    public ModelResult score(Map<String, Double> features) {
        List<String> names = model.featureNames();
        double z = model.intercept();
        List<Contribution> contributions = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            double x = features.getOrDefault(names.get(i), 0.0);
            double c = model.coefficients()[i] * (x - model.means()[i]) / model.stds()[i];
            z += c;
            if (c >= REASON_MIN_CONTRIBUTION) {
                contributions.add(new Contribution(names.get(i), c));
            }
        }
        double score = 1.0 / (1.0 + Math.exp(-z));
        List<String> reasons = contributions.stream()
                .sorted(Comparator.comparingDouble(Contribution::value).reversed())
                .limit(MAX_REASONS)
                .map(c -> reasonCode(c.feature()))
                .toList();
        return new ModelResult(score, reasons);
    }

    @Override
    public String modelVersion() {
        return model.modelVersion();
    }

    /** Checks the Java score against scores computed by scikit-learn at export time. Returns the worst absolute error. */
    public double verifyParity(double tolerance) {
        double worst = 0;
        if (model.paritySamples() == null) {
            return worst;
        }
        for (FraudModel.ParitySample sample : model.paritySamples()) {
            double err = Math.abs(score(sample.features()).score() - sample.expectedScore());
            worst = Math.max(worst, err);
        }
        if (worst > tolerance) {
            throw new IllegalStateException("Train/serve parity check failed, max error " + worst);
        }
        return worst;
    }

    /** The reason code reported when {@code feature} pushes a score up (also listed by GET /v1/model). */
    public static String reasonCode(String feature) {
        return switch (feature) {
            case "log_amount" -> "HIGH_AMOUNT";
            case "is_night" -> "NIGHT_TIME";
            case "device_change" -> "NEW_DEVICE";
            case "country_mismatch" -> "COUNTRY_MISMATCH";
            case "txn_count_1h" -> "VELOCITY_1H";
            case "txn_count_24h" -> "VELOCITY_24H";
            case "log_amount_sum_1h" -> "SPEND_VELOCITY_1H";
            default -> feature.startsWith("mcc_")
                    ? "RISKY_MERCHANT_" + feature.substring(4).toUpperCase(Locale.ROOT)
                    : feature.toUpperCase(Locale.ROOT);
        };
    }

    private record Contribution(String feature, double value) {
    }
}
