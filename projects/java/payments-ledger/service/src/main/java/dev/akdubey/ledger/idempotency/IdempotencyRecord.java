package dev.akdubey.ledger.idempotency;

import java.time.Instant;

/**
 * One row of the idempotency table. {@code lockToken} is the fencing token of the request that currently owns an
 * IN_PROGRESS key; only that request may complete it.
 *
 * @author Animesh Kumar Dubey
 */
public record IdempotencyRecord(String scope, String key, String method, String path, String requestHash,
                                Status status, Integer responseStatus, String responseBody, String lockToken,
                                Instant createdAt, Instant lockedAt, Instant expiresAt) {

    /** Lifecycle of a key. */
    public enum Status { IN_PROGRESS, COMPLETED }

    public StoredResponse response() {
        return responseStatus == null ? null : new StoredResponse(responseStatus, responseBody);
    }
}
