package dev.akdubey.ledger.ledger;

import java.time.Instant;

/**
 * A written posting. Append-only: there is no update or delete path in code, and the database rejects both.
 *
 * @author Animesh Kumar Dubey
 */
public record Posting(long id, String transactionId, String accountId, CurrencyCode currency, Direction direction,
                      long amount, Instant createdAt) {
}
