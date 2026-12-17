package dev.akdubey.ledger.ledger;

import java.time.Instant;
import java.util.List;

/**
 * A balanced journal entry: at least two postings, debits equal to credits in every currency.
 *
 * @author Animesh Kumar Dubey
 */
public record LedgerTransaction(String id, TransactionType type, String paymentId, String description,
                                Instant createdAt, List<Posting> postings) {

    public LedgerTransaction {
        postings = List.copyOf(postings);
    }
}
