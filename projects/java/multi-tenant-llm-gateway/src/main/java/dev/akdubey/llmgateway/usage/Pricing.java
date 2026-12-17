package dev.akdubey.llmgateway.usage;

import dev.akdubey.llmgateway.config.PricingProperties;
import java.math.BigDecimal;
import java.math.RoundingMode;
import org.springframework.stereotype.Component;

/** Cost of a provider call from {@code gateway.pricing}, rounded to 8 decimal places (USD).
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class Pricing {

    private static final BigDecimal MILLION = BigDecimal.valueOf(1_000_000);

    private final PricingProperties properties;

    public Pricing(PricingProperties properties) {
        this.properties = properties;
    }

    public BigDecimal cost(String providerModel, long promptTokens, long completionTokens) {
        PricingProperties.Rate rate = providerModel == null ? null : properties.models().get(providerModel);
        if (rate == null) {
            return BigDecimal.ZERO.setScale(8);
        }
        return rate.inputPerMillion().multiply(BigDecimal.valueOf(promptTokens))
                .add(rate.outputPerMillion().multiply(BigDecimal.valueOf(completionTokens)))
                .divide(MILLION, 8, RoundingMode.HALF_UP);
    }
}
