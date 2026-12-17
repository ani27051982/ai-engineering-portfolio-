package dev.akdubey.ledger.statements;

import java.time.LocalDate;

/**
 * One merchant's day in one currency, as built from payment events by the merchant-statements consumer.
 *
 * @author Animesh Kumar Dubey
 */
public record MerchantStatement(String merchantId, LocalDate day, String currency, int authorizedCount,
                                long authorizedAmount, int capturedCount, long capturedAmount, long feeAmount,
                                long refundedAmount, long settledAmount, int voidedCount, int failedCount,
                                int events) {

    public static MerchantStatement empty(String merchantId, LocalDate day, String currency) {
        return new MerchantStatement(merchantId, day, currency, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    }

    /** This statement with one more event applied. */
    public MerchantStatement plus(StatementDelta d) {
        return new MerchantStatement(merchantId, day, currency, authorizedCount + d.authorizedCount(),
                authorizedAmount + d.authorizedAmount(), capturedCount + d.capturedCount(),
                capturedAmount + d.capturedAmount(), feeAmount + d.feeAmount(), refundedAmount + d.refundedAmount(),
                settledAmount + d.settledAmount(), voidedCount + d.voidedCount(), failedCount + d.failedCount(),
                events + 1);
    }
}
