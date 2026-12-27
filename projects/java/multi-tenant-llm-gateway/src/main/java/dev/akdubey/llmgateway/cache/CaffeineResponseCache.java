package dev.akdubey.llmgateway.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import dev.akdubey.llmgateway.config.GatewayProperties;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** In-process cache (the default). Bounded by size and expired by TTL.
 *
 * @author Animesh Kumar Dubey
 */
public class CaffeineResponseCache implements ResponseCache {

    private final Cache<CacheKey, ChatResponse> cache;
    private final ConcurrentHashMap<String, Long> generations = new ConcurrentHashMap<>();

    public CaffeineResponseCache(GatewayProperties properties) {
        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(properties.cache().ttl())
                .maximumSize(properties.cache().maxSize())
                .build();
    }

    @Override
    public CacheKey current(CacheKey key) {
        return key.withGeneration(Long.toString(generations.getOrDefault(key.tenantId(), 0L)));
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
        generations.merge(tenantId, 1L, Long::sum);
        cache.asMap().keySet().removeIf(k -> k.tenantId().equals(tenantId));
    }
}
