package dev.akdubey.llmgateway.config;

import java.math.BigDecimal;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Price per million tokens for each provider model id ({@code gateway.pricing.models}).
 * Models without an entry cost zero, which {@link ConfigValidator} warns about at startup. A model
 * id with a dot needs brackets in YAML, {@code "[gpt-4.1-mini]"}: Spring Boot reads a dot in a plain
 * key as the start of a nested one and ignores the entry. The values in application.yml are illustrative,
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
            if (inputPerMillion == null || outputPerMillion == null) {
                throw new IllegalArgumentException(
                        "a price in gateway.pricing.models needs both input-per-million and output-per-million");
            }
        }
    }
}
