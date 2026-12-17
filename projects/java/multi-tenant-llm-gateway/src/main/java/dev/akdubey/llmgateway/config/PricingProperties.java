package dev.akdubey.llmgateway.config;

import java.math.BigDecimal;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Price per million tokens for each provider model id ({@code gateway.pricing.models}).
 * Models without an entry cost zero. The values in application.yml are illustrative,
 * not vendor price lists.
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "gateway.pricing")
public record PricingProperties(Map<String, Rate> models) {

    public PricingProperties {
        models = models != null ? Map.copyOf(models) : Map.of();
    }

    public record Rate(BigDecimal inputPerMillion, BigDecimal outputPerMillion) {
        public Rate {
            inputPerMillion = inputPerMillion != null ? inputPerMillion : BigDecimal.ZERO;
            outputPerMillion = outputPerMillion != null ? outputPerMillion : BigDecimal.ZERO;
        }
    }
}
