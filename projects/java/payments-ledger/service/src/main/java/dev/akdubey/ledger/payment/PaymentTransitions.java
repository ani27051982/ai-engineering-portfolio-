package dev.akdubey.ledger.payment;

import static dev.akdubey.ledger.payment.PaymentState.AUTHORIZED;
import static dev.akdubey.ledger.payment.PaymentState.CAPTURED;
import static dev.akdubey.ledger.payment.PaymentState.CREATED;
import static dev.akdubey.ledger.payment.PaymentState.FAILED;
import static dev.akdubey.ledger.payment.PaymentState.PARTIALLY_REFUNDED;
import static dev.akdubey.ledger.payment.PaymentState.REFUNDED;
import static dev.akdubey.ledger.payment.PaymentState.SETTLED;
import static dev.akdubey.ledger.payment.PaymentState.VOIDED;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * The explicit transition table of the payment state machine. Anything not listed is illegal and answered with
 * 409 {@code illegal_transition}. Refunds can be partial, so PARTIALLY_REFUNDED may follow itself, and a
 * refund of the whole remaining amount goes straight to REFUNDED from CAPTURED, SETTLED or PARTIALLY_REFUNDED.
 *
 * <pre>
 * CREATED            -> AUTHORIZED, VOIDED, FAILED
 * AUTHORIZED         -> CAPTURED, VOIDED, FAILED
 * CAPTURED           -> SETTLED, PARTIALLY_REFUNDED, REFUNDED
 * SETTLED            -> PARTIALLY_REFUNDED, REFUNDED
 * PARTIALLY_REFUNDED -> PARTIALLY_REFUNDED, REFUNDED
 * VOIDED, FAILED, REFUNDED: terminal
 * </pre>
 *
 * @author Animesh Kumar Dubey
 */
public final class PaymentTransitions {

    private static final Map<PaymentState, EnumSet<PaymentState>> ALLOWED = new EnumMap<>(PaymentState.class);

    static {
        ALLOWED.put(CREATED, EnumSet.of(AUTHORIZED, VOIDED, FAILED));
        ALLOWED.put(AUTHORIZED, EnumSet.of(CAPTURED, VOIDED, FAILED));
        ALLOWED.put(CAPTURED, EnumSet.of(SETTLED, PARTIALLY_REFUNDED, REFUNDED));
        ALLOWED.put(SETTLED, EnumSet.of(PARTIALLY_REFUNDED, REFUNDED));
        ALLOWED.put(PARTIALLY_REFUNDED, EnumSet.of(PARTIALLY_REFUNDED, REFUNDED));
        ALLOWED.put(VOIDED, EnumSet.noneOf(PaymentState.class));
        ALLOWED.put(FAILED, EnumSet.noneOf(PaymentState.class));
        ALLOWED.put(REFUNDED, EnumSet.noneOf(PaymentState.class));
    }

    private PaymentTransitions() {
    }

    public static boolean isAllowed(PaymentState from, PaymentState to) {
        return ALLOWED.get(from).contains(to);
    }

    public static Set<PaymentState> allowedFrom(PaymentState from) {
        return EnumSet.copyOf(ALLOWED.get(from));
    }

    public static boolean isTerminal(PaymentState state) {
        return ALLOWED.get(state).isEmpty();
    }

    /** Throws 409 {@code illegal_transition} with both states in the problem body. */
    public static void require(String paymentId, PaymentState from, PaymentState to) {
        if (!isAllowed(from, to)) {
            throw new LedgerException(ErrorCode.ILLEGAL_STATE_TRANSITION,
                    "payment " + paymentId + " cannot go from " + from + " to " + to,
                    Map.of("payment_id", paymentId, "from_state", from.name(), "to_state", to.name()));
        }
    }
}
