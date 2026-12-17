package dev.akdubey.ledger.ledger;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Fee arithmetic: basis points with banker's rounding, the fixed part, and the cap at the amount.
 *
 * @author Animesh Kumar Dubey
 */
class FeesTest {

    @ParameterizedTest(name = "{0} at {1} bps + {2} = {3}")
    @CsvSource({
            "10000, 290, 30, 320",   // 290 exactly
            "1250, 200, 0, 25",      // 25.0
            "125, 200, 0, 2",        // 2.5 -> 2 (half to even)
            "175, 200, 0, 4",        // 3.5 -> 4 (half to even)
            "1, 290, 30, 1",         // capped at the amount
            "999999, 0, 0, 0",
            "100000000, 10000, 0, 100000000"
    })
    void computesFees(long amount, int bps, long fixed, long expected) {
        assertThat(Fees.fee(amount, bps, fixed)).isEqualTo(expected);
    }

    @Test
    void zeroAmountHasNoFee() {
        assertThat(Fees.fee(0, 290, 30)).isZero();
    }
}
