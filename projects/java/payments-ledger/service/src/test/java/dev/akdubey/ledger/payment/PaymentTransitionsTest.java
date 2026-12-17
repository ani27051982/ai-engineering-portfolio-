package dev.akdubey.ledger.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The explicit transition table, checked pair by pair against the specification.
 *
 * @author Animesh Kumar Dubey
 */
class PaymentTransitionsTest {

    static final Map<PaymentState, Set<PaymentState>> SPEC = Map.of(
            PaymentState.CREATED, EnumSet.of(PaymentState.AUTHORIZED, PaymentState.VOIDED, PaymentState.FAILED),
            PaymentState.AUTHORIZED, EnumSet.of(PaymentState.CAPTURED, PaymentState.VOIDED, PaymentState.FAILED),
            PaymentState.CAPTURED, EnumSet.of(PaymentState.SETTLED, PaymentState.PARTIALLY_REFUNDED,
                    PaymentState.REFUNDED),
            PaymentState.SETTLED, EnumSet.of(PaymentState.PARTIALLY_REFUNDED, PaymentState.REFUNDED),
            PaymentState.PARTIALLY_REFUNDED, EnumSet.of(PaymentState.PARTIALLY_REFUNDED, PaymentState.REFUNDED),
            PaymentState.VOIDED, EnumSet.noneOf(PaymentState.class),
            PaymentState.FAILED, EnumSet.noneOf(PaymentState.class),
            PaymentState.REFUNDED, EnumSet.noneOf(PaymentState.class));

    @Test
    void everyPairMatchesTheSpecification() {
        int checked = 0;
        for (PaymentState from : PaymentState.values()) {
            for (PaymentState to : PaymentState.values()) {
                assertThat(PaymentTransitions.isAllowed(from, to)).as(from + " -> " + to)
                        .isEqualTo(SPEC.get(from).contains(to));
                checked++;
            }
        }
        assertThat(checked).isEqualTo(64);
    }

    @Test
    void terminalStatesHaveNoWayOut() {
        assertThat(EnumSet.allOf(PaymentState.class).stream().filter(PaymentTransitions::isTerminal))
                .containsExactlyInAnyOrder(PaymentState.VOIDED, PaymentState.FAILED, PaymentState.REFUNDED);
    }

    @Test
    void illegalMovesAre409WithBothStates() {
        assertThatThrownBy(() -> PaymentTransitions.require("pay_1", PaymentState.VOIDED, PaymentState.CAPTURED))
                .isInstanceOfSatisfying(LedgerException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.ILLEGAL_STATE_TRANSITION);
                    assertThat(e.code().status().value()).isEqualTo(409);
                    assertThat(e.properties()).containsEntry("from_state", "VOIDED")
                            .containsEntry("to_state", "CAPTURED");
                });
    }
}
