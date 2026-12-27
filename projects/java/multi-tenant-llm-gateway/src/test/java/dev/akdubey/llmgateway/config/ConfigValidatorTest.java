package dev.akdubey.llmgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.llmgateway.config.GatewayProperties.RouteTarget;
import dev.akdubey.llmgateway.config.GatewayProperties.TenantProperties;
import dev.akdubey.llmgateway.provider.EchoProvider;
import dev.akdubey.llmgateway.provider.FailingProvider;
import dev.akdubey.llmgateway.tools.ToolRegistry;
import dev.akdubey.llmgateway.usage.Pricing;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.core.io.ByteArrayResource;

/** Prices of model ids with a dot, and what startup says about prices and tenant ids that cannot work.
 *
 * @author Animesh Kumar Dubey
 */
@ExtendWith(OutputCaptureExtension.class)
class ConfigValidatorTest {

    @EnableConfigurationProperties(PricingProperties.class)
    static class PricingOnly {
    }

    private static ApplicationContextRunner withYaml(String yaml) {
        return new ApplicationContextRunner().withUserConfiguration(PricingOnly.class).withInitializer(context -> {
            try {
                new YamlPropertySourceLoader().load("test", new ByteArrayResource(yaml.getBytes()))
                        .forEach(context.getEnvironment().getPropertySources()::addFirst);
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
    }

    @Test
    void modelIdWithADotIsPricedWhenItIsInBrackets() {
        withYaml("""
                gateway:
                  pricing:
                    models:
                      "[gpt-4.1-mini]": { input-per-million: 2, output-per-million: 8 }
                """).run(context -> assertThat(new Pricing(context.getBean(PricingProperties.class))
                .cost("gpt-4.1-mini", 1_000_000, 0)).isEqualByComparingTo("2"));
    }

    /** Spring Boot drops the entry without an error; the warning below is what tells the operator. */
    @Test
    void modelIdWithADotHasNoPriceWithoutTheBrackets() {
        withYaml("""
                gateway:
                  pricing:
                    models:
                      gpt-4.1-mini: { input-per-million: 2, output-per-million: 8 }
                """).run(context -> assertThat(context.getBean(PricingProperties.class).models()).isEmpty());
    }

    @Test
    void priceWithOnlyOneOfItsRatesStopsTheStartup() {
        withYaml("""
                gateway:
                  pricing:
                    models:
                      model-a: { input-per-million: 2 }
                """).run(context -> assertThat(context).getFailure().rootCause()
                .hasMessageContaining("both input-per-million and output-per-million"));
    }

    private static ConfigValidator validator(String tenantId, List<RouteTarget> targets) {
        var properties = new GatewayProperties("admin-key", null,
                new GatewayProperties.RoutingProperties(Duration.ofSeconds(1), 3, Map.of("fast", targets)), null, null,
                List.of(new TenantProperties(tenantId, "key", Set.of("fast"), 1, 1, null)));
        return new ConfigValidator(properties, new PricingProperties(null), List.of(new EchoProvider(),
                new FailingProvider("failing", FailingProvider.Mode.ERROR, Duration.ZERO)), new ToolRegistry(List.of()));
    }

    @Test
    void routeTargetWithoutAPriceIsNamedInTheLog(CapturedOutput output) {
        validator("alpha", List.of(new RouteTarget("failing", "broken"), new RouteTarget("echo", "echo-unpriced")))
                .afterPropertiesSet();
        assertThat(output).contains("no price for 'echo-unpriced'").contains("\"[echo-unpriced]\"")
                .doesNotContain("no price for 'broken'");
    }

    @Test
    void tenantIdsUsedByTheAuditTrailAreRefused() {
        for (String reserved : List.of("admin", "unauthenticated")) {
            assertThatThrownBy(() -> validator(reserved, List.of(new RouteTarget("echo", "e"))).afterPropertiesSet())
                    .hasMessageContaining("tenant id '" + reserved + "' is reserved");
        }
    }
}
