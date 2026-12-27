package dev.akdubey.llmgateway.config;

import dev.akdubey.llmgateway.provider.FailingProvider;
import dev.akdubey.llmgateway.provider.LlmProvider;
import dev.akdubey.llmgateway.tools.ToolRegistry;
import dev.akdubey.llmgateway.usage.UsageEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;

/**
 * Fails fast at startup when tenants reference models or tools that do not exist,
 * or routes reference providers that are not registered. Warns about route targets without a price,
 * whose usage the ledger would show as free.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class ConfigValidator implements InitializingBean {

    private static final Logger log = LoggerFactory.getLogger(ConfigValidator.class);

    private final GatewayProperties properties;
    private final PricingProperties pricing;
    private final Set<String> providerNames;
    private final Set<String> neverServing;
    private final ToolRegistry toolRegistry;

    public ConfigValidator(GatewayProperties properties, PricingProperties pricing, List<LlmProvider> providers,
                           ToolRegistry toolRegistry) {
        this.properties = properties;
        this.pricing = pricing;
        this.neverServing = providers.stream().filter(FailingProvider.class::isInstance).map(LlmProvider::name)
                .collect(Collectors.toSet());
        this.providerNames = providers.stream().map(LlmProvider::name).collect(Collectors.toSet());
        this.toolRegistry = toolRegistry;
    }

    @Override
    public void afterPropertiesSet() {
        List<String> problems = new ArrayList<>();
        var routes = properties.routing().models();
        routes.forEach((model, targets) -> {
            if (targets == null || targets.isEmpty()) {
                problems.add("model '" + model + "' has no provider targets");
                return;
            }
            targets.stream()
                    .filter(t -> !providerNames.contains(t.provider()))
                    .forEach(t -> problems.add("model '" + model + "' references unknown provider '" + t.provider() + "'"));
            targets.stream()
                    .filter(t -> !neverServing.contains(t.provider()) && !pricing.models().containsKey(t.model()))
                    .forEach(t -> log.warn("model '{}': no price for '{}' in gateway.pricing.models, its usage costs 0 "
                            + "(an id with a dot is written \"[{}]\" there)", model, t.model(), t.model()));
        });
        Set<String> seenKeys = new java.util.HashSet<>();
        properties.tenants().forEach(t -> {
            if (Set.of(UsageEvent.UNAUTHENTICATED, UsageEvent.ADMIN).contains(t.id())) {
                problems.add("tenant id '" + t.id() + "' is reserved for the audit trail");
            }
            if (!seenKeys.add(t.apiKey())) {
                problems.add("tenant '" + t.id() + "' reuses an API key");
            }
            t.allowedModels().stream()
                    .filter(m -> !routes.containsKey(m))
                    .forEach(m -> problems.add("tenant '" + t.id() + "' allows unrouted model '" + m + "'"));
            t.allowedTools().stream()
                    .filter(tool -> toolRegistry.find(tool).isEmpty())
                    .forEach(tool -> problems.add("tenant '" + t.id() + "' allows unknown tool '" + tool + "'"));
        });
        if (!problems.isEmpty()) {
            throw new IllegalStateException("Invalid gateway configuration: " + String.join("; ", problems));
        }
    }
}
