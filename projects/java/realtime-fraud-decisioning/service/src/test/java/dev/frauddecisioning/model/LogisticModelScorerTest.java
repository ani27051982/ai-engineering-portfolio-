package dev.frauddecisioning.model;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.frauddecisioning.features.FeatureSnapshot;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.DefaultResourceLoader;

/**
 * Tests for the logistic model scorer: parity with scikit-learn, vectorizing,
 * explanations and reason codes.
 *
 * @author Animesh Kumar Dubey
 */
class LogisticModelScorerTest {

    private final FraudModel model = ModelLoader.load(new DefaultResourceLoader(), new ObjectMapper(),
            "classpath:model/fraud_model.json");
    private final LogisticModelScorer scorer = new LogisticModelScorer(model);

    @Test
    void matchesScikitLearnOnExportedParitySamples() {
        assertThat(model.paritySamples()).isNotEmpty();
        for (FraudModel.ParitySample sample : model.paritySamples()) {
            assertThat(scorer.score(sample.features()).score()).isCloseTo(sample.expectedScore(), within(1e-9));
        }
        assertThat(scorer.verifyParity(1e-9)).isLessThan(1e-9);
    }

    @Test
    void vectorizerProducesOnlyFeaturesTheModelKnows() {
        Map<String, Double> features = FeatureVectorizer.vectorize(
                tx("t1", "a1", "42.50", "gift_cards", "US", "d", T0), FeatureSnapshot.empty());
        assertThat(model.featureNames()).containsAll(features.keySet());
    }

    @Test
    void riskyContextScoresHigherAndExplainsWhy() {
        ModelResult benign = scorer.score(FeatureVectorizer.vectorize(
                tx("t1", "a1", "42.50", "grocery", "US", "dev-a", T0), FeatureSnapshot.empty()));
        ModelResult risky = scorer.score(FeatureVectorizer.vectorize(
                tx("t2", "a1", "900.00", "gift_cards", "GB", "dev-b", T0.plus(Duration.ofHours(12))),
                new FeatureSnapshot(4, 1200, 6, 1500, true, true, false)));

        assertThat(benign.score()).isBetween(0.0, 1.0).isLessThan(risky.score());
        assertThat(benign.reasons()).isEmpty();
        assertThat(risky.reasons()).isNotEmpty().hasSizeLessThanOrEqualTo(3).contains("VELOCITY_1H");
    }

    @Test
    void mapsFeatureNamesToReasonCodes() {
        assertThat(LogisticModelScorer.reasonCode("device_change")).isEqualTo("NEW_DEVICE");
        assertThat(LogisticModelScorer.reasonCode("mcc_gift_cards")).isEqualTo("RISKY_MERCHANT_GIFT_CARDS");
    }
}
