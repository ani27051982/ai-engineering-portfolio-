package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.config.GatewayProperties;
import java.util.HexFormat;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tenants from {@code gateway.tenants} held in memory (the default without Postgres).
 * Keys are looked up by their SHA-256 hash, so the plaintext is not kept and the lookup does
 * not leak key prefixes through timing.
 *
 * @author Animesh Kumar Dubey
 */
public class ConfigTenantRegistry implements TenantRegistry {

    private final Map<String, Tenant> byId = new ConcurrentHashMap<>();
    private final Map<String, Tenant> byKeyHash = new ConcurrentHashMap<>();

    public ConfigTenantRegistry(GatewayProperties properties) {
        for (GatewayProperties.TenantProperties p : properties.tenants()) {
            Tenant tenant = new Tenant(p.id(), p.allowedModels(), p.requestsPerMinute(),
                    p.monthlyTokenBudget(), p.allowedTools());
            byId.put(p.id(), tenant);
            byKeyHash.put(ApiKeys.hashHex(p.apiKey()), tenant);
        }
    }

    @Override
    public Optional<Tenant> findByApiKey(String apiKey) {
        if (apiKey == null || apiKey.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(byKeyHash.get(HexFormat.of().formatHex(ApiKeys.hash(apiKey))));
    }

    @Override
    public Optional<Tenant> findById(String id) {
        return Optional.ofNullable(byId.get(id));
    }

    @Override
    public IssuedKey issueKey(String tenantId, String label) {
        Tenant tenant = findById(tenantId).orElseThrow(() -> new NoSuchElementException(tenantId));
        String key = ApiKeys.newKey();
        byKeyHash.put(ApiKeys.hashHex(key), tenant);
        return new IssuedKey(tenantId, ApiKeys.keyId(key), key);
    }
}
