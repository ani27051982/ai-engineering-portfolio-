package dev.akdubey.ledger.payment;

import dev.akdubey.ledger.ledger.CurrencyCode;
import java.time.Instant;

/**
 * A payment row. Amounts are minor units. {@code version} counts state changes and doubles as the optimistic lock;
 * the payment's event sequence number is {@code version + 1}.
 *
 * @author Animesh Kumar Dubey
 */
public record Payment(String id, String merchantId, long amount, CurrencyCode currency, PaymentState state,
                      long authorizedAmount, long capturedAmount, long refundedAmount, long feeAmount,
                      long settledAmount, String processorRef, String customerRef, String description,
                      String failureReason, long version, Instant createdAt, Instant updatedAt) {

    /** What is still refundable: captured minus refunded so far. */
    public long refundable() {
        return capturedAmount - refundedAmount;
    }

    /** The same payment in a new state, one version later. */
    public Payment moved(PaymentState to, Instant at) {
        return new Payment(id, merchantId, amount, currency, to, authorizedAmount, capturedAmount, refundedAmount,
                feeAmount, settledAmount, processorRef, customerRef, description, failureReason, version + 1,
                createdAt, at);
    }

    public Payment withAuthorization(long authorized, String processorRef) {
        return new Payment(id, merchantId, amount, currency, state, authorized, capturedAmount, refundedAmount,
                feeAmount, settledAmount, processorRef, customerRef, description, failureReason, version, createdAt,
                updatedAt);
    }

    public Payment withCapture(long captured, long fee) {
        return new Payment(id, merchantId, amount, currency, state, authorizedAmount, captured, refundedAmount, fee,
                settledAmount, processorRef, customerRef, description, failureReason, version, createdAt, updatedAt);
    }

    public Payment withRefunded(long refunded) {
        return new Payment(id, merchantId, amount, currency, state, authorizedAmount, capturedAmount, refunded,
                feeAmount, settledAmount, processorRef, customerRef, description, failureReason, version, createdAt,
                updatedAt);
    }

    public Payment withSettled(long settled) {
        return new Payment(id, merchantId, amount, currency, state, authorizedAmount, capturedAmount, refundedAmount,
                feeAmount, settled, processorRef, customerRef, description, failureReason, version, createdAt,
                updatedAt);
    }

    public Payment withFailure(String reason) {
        return new Payment(id, merchantId, amount, currency, state, authorizedAmount, capturedAmount, refundedAmount,
                feeAmount, settledAmount, processorRef, customerRef, description, reason, version, createdAt,
                updatedAt);
    }
}
