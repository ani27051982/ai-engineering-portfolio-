package dev.akdubey.llmgateway.config;

import dev.akdubey.llmgateway.provider.LlmProvider;
import dev.akdubey.llmgateway.tools.ToolRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;

/**
 * Fails fast at startup when tenants reference models or tools that do not exist,
 * or routes reference providers that are not registered.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class ConfigValidator implements InitializingBean {

    private final GatewayProperties properties;
    private final Set<String> providerNames;
    private final ToolRegistry toolRegistry;

    public ConfigValidator(GatewayProperties properties, List<LlmProvider> providers, ToolRegistry toolRegistry) {
        this.properties = properties;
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
        });
        Set<String> seenKeys = new java.util.HashSet<>();
        properties.tenants().forEach(t -> {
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
