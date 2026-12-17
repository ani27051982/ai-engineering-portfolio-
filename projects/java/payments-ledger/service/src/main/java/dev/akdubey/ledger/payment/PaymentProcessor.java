package dev.akdubey.ledger.payment;

/**
 * The card processor that authorizes payments. Only a simulated, deterministic processor exists here; a real one
 * would sit behind the same interface.
 *
 * @author Animesh Kumar Dubey
 */
public interface PaymentProcessor {

    /** Outcome of an authorization request. */
    sealed interface Authorization permits Approved, Declined {
    }

    /** Approved, with the processor's reference that settlement files carry. */
    record Approved(String processorRef) implements Authorization {
    }

    /** Declined, with a machine readable reason. */
    record Declined(String reason) implements Authorization {
    }

    Authorization authorize(Payment payment);
}
