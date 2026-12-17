package dev.frauddecisioning.api;

import dev.frauddecisioning.config.FraudProperties;
import dev.frauddecisioning.model.FraudModel;
import dev.frauddecisioning.model.LogisticModelScorer;
import dev.frauddecisioning.rules.RulesEngine;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.springframework.core.env.Environment;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Read only description of the loaded model and the decision policy around it, for operators and the web UI.
 * Everything here is already in the model file or the configuration; nothing is computed per request.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class ModelInfoController {

    /**
     * @param reasonCode  the code a decision reports when this feature pushes the score up
     * @param coefficient weight on the standardised feature ((x - mean) / std), in log odds
     */
    public record Feature(String name, String reasonCode, double coefficient, double mean, double std) {
    }

    public record Thresholds(double review, double decline, double exportedReview) {
    }

    public record Rules(List<String> blockedCountries, BigDecimal maxAmount, BigDecimal fallbackReviewAmount,
                        int fallbackVelocity1hLimit) {
    }

    /**
     * @param stores                which optional stores are active: postgres, redis, kafka (empty means all in memory)
     * @param faultInjectionEnabled whether {@code /v1/admin/fault-injection} exists
     */
    public record ModelInfo(String modelVersion, String modelType, int schemaVersion, double intercept,
                            long timeoutMs, List<Feature> features, Thresholds thresholds, Rules rules,
                            List<String> stores, boolean faultInjectionEnabled) {
    }

    private final ModelInfo info;

    public ModelInfoController(FraudModel model, RulesEngine rulesEngine, FraudProperties props, Environment env) {
        List<Feature> features = new ArrayList<>();
        for (int i = 0; i < model.featureNames().size(); i++) {
            String name = model.featureNames().get(i);
            features.add(new Feature(name, LogisticModelScorer.reasonCode(name), model.coefficients()[i],
                    model.means()[i], model.stds()[i]));
        }
        FraudProperties.Rules rules = props.rules();
        List<String> stores = Arrays.stream(env.getActiveProfiles())
                .filter(p -> p.equals("postgres") || p.equals("redis") || p.equals("kafka"))
                .sorted()
                .toList();
        this.info = new ModelInfo(model.modelVersion(), model.modelType(), model.schemaVersion(), model.intercept(),
                props.model().timeoutMs(), List.copyOf(features),
                new Thresholds(rulesEngine.reviewThreshold(), rulesEngine.declineThreshold(), model.threshold()),
                new Rules(List.copyOf(rules.blockedCountries()), rules.maxAmount(), rules.fallbackReviewAmount(),
                        rules.fallbackVelocity1hLimit()),
                stores, props.admin().faultInjectionEnabled());
    }

    @GetMapping("/v1/model")
    public ModelInfo model() {
        return info;
    }
}
