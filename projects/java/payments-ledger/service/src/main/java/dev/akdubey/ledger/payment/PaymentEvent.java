package dev.akdubey.ledger.payment;

import java.time.Instant;
import java.util.UUID;

/**
 * One entry of a payment's state history, written in the same transaction as the state change, its ledger
 * transaction and its outbox row. {@code amount} is what the step moved: the authorized, captured, refunded,
 * settled or released amount. The actor is who took the step; both parts are null for steps from before there was a
 * sign-in.
 *
 * @author Animesh Kumar Dubey
 */
public record PaymentEvent(UUID id, String paymentId, int seq, PaymentState fromState, PaymentState toState,
                           long amount, String ledgerTransactionId, String reason, Instant createdAt,
                           String actorId, String actorName) {
}
