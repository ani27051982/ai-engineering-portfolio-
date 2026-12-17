package dev.akdubey.llmobs.ingest;

/**
 * Ingest rate limit per API key.
 *
 * @author Animesh Kumar Dubey
 */
public interface RateLimiter {

    /** @return 0 when the batch may be ingested, otherwise whole seconds until it may be retried */
    long tryAcquire(String apiKey);
}
