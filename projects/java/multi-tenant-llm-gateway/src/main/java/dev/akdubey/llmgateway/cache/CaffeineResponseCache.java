package dev.akdubey.llmgateway.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import dev.akdubey.llmgateway.config.GatewayProperties;
import java.util.Optional;

/** In-process cache (the default). Bounded by size and expired by TTL.
 *
 * @author Animesh Kumar Dubey
 */
public class CaffeineResponseCache implements ResponseCache {

    private final Cache<CacheKey, ChatResponse> cache;

    public CaffeineResponseCache(GatewayProperties properties) {
        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(properties.cache().ttl())
                .maximumSize(properties.cache().maxSize())
                .build();
    }

    @Override
    public Optional<ChatResponse> get(CacheKey key) {
        return Optional.ofNullable(cache.getIfPresent(key));
    }

    @Override
    public void put(CacheKey key, ChatResponse response) {
        cache.put(key, response);
    }

    @Override
    public void invalidateTenant(String tenantId) {
        cache.asMap().keySet().removeIf(k -> k.tenantId().equals(tenantId));
    }
}
