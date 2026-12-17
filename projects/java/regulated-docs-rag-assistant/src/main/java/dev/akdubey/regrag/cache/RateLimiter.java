package dev.akdubey.regrag.cache;

/**
 * Fixed one-minute windows per client for /v1/ask. Local per replica by default, shared through Redis when
 * configured.
 *
 * @author Animesh Kumar Dubey
 */
public interface RateLimiter {

    /** @return true when the request may go ahead */
    boolean allow(String client);
}
