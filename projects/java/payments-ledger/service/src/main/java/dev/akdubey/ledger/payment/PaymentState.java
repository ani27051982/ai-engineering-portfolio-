package dev.akdubey.ledger.payment;

/**
 * Payment lifecycle states. VOIDED, FAILED and REFUNDED are terminal.
 *
 * @author Animesh Kumar Dubey
 */
public enum PaymentState {
    CREATED, AUTHORIZED, CAPTURED, SETTLED, VOIDED, FAILED, PARTIALLY_REFUNDED, REFUNDED
}
