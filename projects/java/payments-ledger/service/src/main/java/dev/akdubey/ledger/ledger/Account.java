package dev.akdubey.ledger.ledger;

import java.time.Instant;

/**
 * A ledger account. Unique by (code, currency); the id is derived from both (see {@link AccountIds}).
 *
 * @author Animesh Kumar Dubey
 */
public record Account(String id, String code, AccountType type, CurrencyCode currency, boolean system,
                      Instant createdAt) {
}
