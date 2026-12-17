package dev.akdubey.llmgateway.tenant;

/** Per-tenant request rate limit.
 *
 * @author Animesh Kumar Dubey
 */
public interface RateLimiter {

    /** @return 0 when the request may proceed, otherwise whole seconds until it may be retried */
    long tryAcquire(Tenant tenant);
}
