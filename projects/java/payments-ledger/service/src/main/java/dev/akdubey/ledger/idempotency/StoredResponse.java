package dev.akdubey.ledger.idempotency;

/**
 * A response as it is stored under an idempotency key and replayed: the HTTP status and the exact JSON body.
 * Status 400 and above are problem documents ({@code application/problem+json}).
 *
 * @author Animesh Kumar Dubey
 */
public record StoredResponse(int status, String body) {

    public boolean isProblem() {
        return status >= 400;
    }
}
