package dev.akdubey.ledger.payment;

import java.util.List;

/**
 * A payment with its full state history and the ids of the ledger transactions it caused, oldest first.
 *
 * @author Animesh Kumar Dubey
 */
public record PaymentDetails(Payment payment, List<PaymentEvent> history, List<String> ledgerTransactionIds) {
}
