package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.config.GatewayProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.springframework.stereotype.Component;

/**
 * Resolves API keys to tenants. Keys are compared in constant time to avoid
 * leaking key prefixes through response timing.
 */
@Component
public class TenantRegistry {

    private final Map<String, Tenant> byId = new HashMap<>();
    private final Map<String, Tenant> byApiKey = new HashMap<>();

    public TenantRegistry(GatewayProperties properties) {
        for (GatewayProperties.TenantProperties p : properties.tenants()) {
            Tenant tenant = new Tenant(p.id(), p.allowedModels(), p.requestsPerMinute(),
                    p.monthlyTokenBudget(), p.allowedTools());
            byId.put(p.id(), tenant);
            byApiKey.put(p.apiKey(), tenant);
        }
    }

    public Optional<Tenant> findByApiKey(String apiKey) {
        if (apiKey == null || apiKey.isBlank()) {
            return Optional.empty();
        }
        byte[] candidate = apiKey.getBytes(StandardCharsets.UTF_8);
        Tenant match = null;
        for (Map.Entry<String, Tenant> e : byApiKey.entrySet()) {
            if (MessageDigest.isEqual(candidate, e.getKey().getBytes(StandardCharsets.UTF_8))) {
                match = e.getValue();
            }
        }
        return Optional.ofNullable(match);
    }

    public Optional<Tenant> findById(String id) {
        return Optional.ofNullable(byId.get(id));
    }
}
