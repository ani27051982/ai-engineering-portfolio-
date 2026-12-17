package dev.akdubey.ledger.statements;

import dev.akdubey.ledger.events.PaymentEventMessage;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

/**
 * What one payment event adds to its merchant's statement for the event's UTC day. One pure function, shared by
 * the in-memory and the Postgres projection.
 *
 * @author Animesh Kumar Dubey
 */
public record StatementDelta(String merchantId, LocalDate day, String currency, int authorizedCount,
                             long authorizedAmount, int capturedCount, long capturedAmount, long feeAmount,
                             long refundedAmount, long settledAmount, int voidedCount, int failedCount) {

    public static StatementDelta of(PaymentEventMessage e) {
        LocalDate day = OffsetDateTime.parse(e.occurredAt()).withOffsetSameInstant(ZoneOffset.UTC).toLocalDate();
        int authCount = 0;
        int capCount = 0;
        int voided = 0;
        int failed = 0;
        long auth = 0;
        long cap = 0;
        long fee = 0;
        long refunded = 0;
        long settled = 0;
        switch (e.toState()) {
            case "AUTHORIZED" -> {
                authCount = 1;
                auth = e.amount();
            }
            case "CAPTURED" -> {
                capCount = 1;
                cap = e.amount();
                fee = e.fee();
            }
            case "PARTIALLY_REFUNDED", "REFUNDED" -> refunded = e.amount();
            case "SETTLED" -> settled = e.amount();
            case "VOIDED" -> voided = 1;
            case "FAILED" -> failed = 1;
            default -> {
                // CREATED: counted as an event only.
            }
        }
        return new StatementDelta(e.merchantId(), day, e.currency(), authCount, auth, capCount, cap, fee, refunded,
                settled, voided, failed);
    }
}
