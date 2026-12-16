package dev.frauddecisioning.config;

import java.math.BigDecimal;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * All tunables of the decisioning pipeline, bound from the {@code fraud.*} namespace.
 */
@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(
        @DefaultValue Model model,
        @DefaultValue Thresholds thresholds,
        @DefaultValue Rules rules,
        @DefaultValue Admin admin,
        @DefaultValue Kafka kafka) {

    /**
     * @param path      Spring resource location of the exported model JSON
     * @param timeoutMs time budget for one model call; slower calls fall back to rules only
     */
    public record Model(
            @DefaultValue("classpath:model/fraud_model.json") String path,
            @DefaultValue("50") long timeoutMs) {
    }

    /**
     * @param review  score at or above which a transaction goes to manual review; when unset the
     *                threshold exported with the model is used
     * @param decline score at or above which a transaction is declined
     */
    public record Thresholds(Double review, @DefaultValue("0.80") double decline) {
    }

    /**
     * @param blockedCountries        ISO 3166 alpha 2 codes that are always declined
     * @param maxAmount               amounts above this are always declined
     * @param fallbackReviewAmount    rules only mode: amounts above this go to review
     * @param fallbackVelocity1hLimit rules only mode: more prior transactions than this in one hour go to review
     */
    public record Rules(
            @DefaultValue({"KP", "IR", "SY"}) List<String> blockedCountries,
            @DefaultValue("10000") BigDecimal maxAmount,
            @DefaultValue("2000") BigDecimal fallbackReviewAmount,
            @DefaultValue("5") int fallbackVelocity1hLimit) {
    }

    /**
     * @param faultInjectionEnabled exposes /v1/admin/fault-injection so the fallback path can be shown by hand
     */
    public record Admin(@DefaultValue("false") boolean faultInjectionEnabled) {
    }

    public record Kafka(@DefaultValue("fraud.decisions") String topic) {
    }
}
