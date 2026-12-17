package dev.akdubey.regrag.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.time.Duration;
import java.util.Optional;

/**
 * In-process answer cache (Caffeine, bounded, with a TTL), used when Redis is not configured.
 *
 * @author Animesh Kumar Dubey
 */
public final class LocalAnswerCache implements AnswerCache {

    private final Cache<String, String> cache;

    public LocalAnswerCache(Duration ttl, long maxEntries) {
        this.cache = Caffeine.newBuilder().expireAfterWrite(ttl).maximumSize(maxEntries).build();
    }

    @Override
    public Optional<String> get(String key) {
        return Optional.ofNullable(cache.getIfPresent(key));
    }

    @Override
    public void put(String key, String value) {
        cache.put(key, value);
    }

    @Override
    public String name() {
        return "in-memory";
    }
}
