package dev.akdubey.llmgateway.cache;

/** Response cache key. It always carries the tenant id, so entries can never cross tenants.
 *
 * @author Animesh Kumar Dubey
 */
public record CacheKey(String tenantId, String model, String promptDigest) {

    @Override
    public String toString() {
        return tenantId + "|" + model + "|" + promptDigest;
    }
}
