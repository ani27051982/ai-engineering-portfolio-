package dev.akdubey.ledger.events;

import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentEvent;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.UUID;

/**
 * The Kafka message for one payment transition (schemas/payment-events.v1.schema.json). Serialized in snake_case.
 *
 * @author Animesh Kumar Dubey
 */
public record PaymentEventMessage(int schemaVersion, String eventId, String eventType, String paymentId,
                                  String merchantId, int sequence, String fromState, String toState, long amount,
                                  String currency, long fee, String ledgerTransactionId, long authorizedAmount,
                                  long capturedAmount, long refundedAmount, long settledAmount, String failureReason,
                                  String occurredAt) {

    public static final int SCHEMA_VERSION = 1;

    /** Deterministic: the same transition always has the same event id, which makes consumers idempotent. */
    public static UUID eventId(String paymentId, int sequence) {
        return UUID.nameUUIDFromBytes(("payment-event|" + paymentId + "|" + sequence).getBytes(StandardCharsets.UTF_8));
    }

    public static String eventType(String toState) {
        return "payment." + toState.toLowerCase(Locale.ROOT);
    }

    /** Builds the message from the payment as it is after the transition and the event row describing it. */
    public static PaymentEventMessage of(Payment after, PaymentEvent event, long fee) {
        return new PaymentEventMessage(SCHEMA_VERSION, event.id().toString(), eventType(event.toState().name()),
                after.id(), after.merchantId(), event.seq(),
                event.fromState() == null ? null : event.fromState().name(), event.toState().name(), event.amount(),
                after.currency().name(), fee, event.ledgerTransactionId(), after.authorizedAmount(),
                after.capturedAmount(), after.refundedAmount(), after.settledAmount(), after.failureReason(),
                event.createdAt().toString());
    }
}
