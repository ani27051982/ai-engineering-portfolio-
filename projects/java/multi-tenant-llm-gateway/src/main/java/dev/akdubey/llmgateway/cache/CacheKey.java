package dev.akdubey.llmgateway.cache;

/**
 * Response cache key. It always carries the tenant id, so entries can never cross tenants.
 *
 * @param generation the tenant's cache generation when the request started, from
 *                   {@link ResponseCache#current}; {@code null} when it could not be read, and then
 *                   the request neither reads nor writes the cache
 *
 * @author Animesh Kumar Dubey
 */
public record CacheKey(String tenantId, String model, String promptDigest, String generation) {

    CacheKey withGeneration(String current) {
        return new CacheKey(tenantId, model, promptDigest, current);
    }
}
