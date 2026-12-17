package dev.frauddecisioning.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import java.util.List;
import java.util.Map;

/**
 * The model file written by training/train.py. See training/fraud_training/export.py for the schema.
 *
 * @author Animesh Kumar Dubey
 */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
@JsonIgnoreProperties(ignoreUnknown = true)
public record FraudModel(
        int schemaVersion,
        String modelVersion,
        String modelType,
        List<String> featureNames,
        double[] means,
        double[] stds,
        double[] coefficients,
        double intercept,
        double threshold,
        List<ParitySample> paritySamples) {

    @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
    public record ParitySample(Map<String, Double> features, double expectedScore) {
    }

    /** Fails fast on a file the scorer cannot use. */
    public FraudModel validate() {
        if (!"logistic_regression".equals(modelType)) {
            throw new IllegalStateException("Unsupported model type: " + modelType);
        }
        int n = featureNames == null ? 0 : featureNames.size();
        if (n == 0 || means == null || stds == null || coefficients == null
                || means.length != n || stds.length != n || coefficients.length != n) {
            throw new IllegalStateException("Model arrays do not match feature_names (" + n + ")");
        }
        for (double std : stds) {
            if (!(std > 0)) {
                throw new IllegalStateException("Model stds must be positive");
            }
        }
        if (!(threshold > 0 && threshold < 1)) {
            throw new IllegalStateException("Model threshold must be in (0, 1)");
        }
        return this;
    }
}
