package dev.akdubey.llmgateway.usage;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.llmgateway.config.PricingProperties;
import java.math.BigDecimal;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests for usage pricing per million prompt and completion tokens, and
 * unpriced models.
 *
 * @author Animesh Kumar Dubey
 */
class PricingTest {

    private final Pricing pricing = new Pricing(new PricingProperties(Map.of(
            "model-a", new PricingProperties.Rate(new BigDecimal("0.50"), new BigDecimal("1.50")))));

    @Test
    void costIsPromptAndCompletionAtTheirRatesPerMillion() {
        // 13 * 0.50 / 1e6 + 13 * 1.50 / 1e6 = 0.000026
        assertThat(pricing.cost("model-a", 13, 13)).isEqualByComparingTo("0.00002600");
        assertThat(pricing.cost("model-a", 1_000_000, 0)).isEqualByComparingTo("0.5");
    }

    @Test
    void unpricedModelsCostZero() {
        assertThat(pricing.cost("unknown", 500, 500)).isEqualByComparingTo(BigDecimal.ZERO);
        assertThat(pricing.cost(null, 500, 500)).isEqualByComparingTo(BigDecimal.ZERO);
    }
}
