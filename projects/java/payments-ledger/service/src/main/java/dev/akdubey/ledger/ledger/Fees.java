package dev.akdubey.ledger.ledger;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * Merchant fee on a capture: {@code round_half_even(amount * fee_bps / 10000) + fee_fixed}, capped at the amount so
 * the merchant's share is never negative. Banker's rounding keeps the rounding error unbiased across many payments.
 *
 * @author Animesh Kumar Dubey
 */
public final class Fees {

    public static final int DEFAULT_FEE_BPS = 290;
    public static final long DEFAULT_FEE_FIXED = 30;

    private Fees() {
    }

    public static long fee(long amount, int feeBps, long feeFixed) {
        if (amount <= 0) {
            return 0;
        }
        long variable = BigDecimal.valueOf(amount)
                .multiply(BigDecimal.valueOf(feeBps))
                .divide(BigDecimal.valueOf(10_000), 0, RoundingMode.HALF_EVEN)
                .longValueExact();
        return Math.min(amount, Math.addExact(variable, feeFixed));
    }
}
