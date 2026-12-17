package dev.akdubey.ledger.payment;

import dev.akdubey.ledger.ledger.AccountIds;
import java.util.Locale;

/**
 * Deterministic stand-in for a card processor, labelled as such: it approves everything except a customer
 * reference containing "decline" (reason {@code card_declined}) or an amount over {@code maxAmount} minor units
 * (reason {@code amount_over_limit}). The processor reference is derived from the payment id, so the same payment
 * always gets the same reference.
 *
 * @author Animesh Kumar Dubey
 */
public class SimulatedProcessor implements PaymentProcessor {

    private final long maxAmount;

    public SimulatedProcessor(long maxAmount) {
        this.maxAmount = maxAmount;
    }

    public static String processorRef(String paymentId) {
        return "psp_" + AccountIds.sha256Hex("psp|" + paymentId).substring(0, 16);
    }

    @Override
    public Authorization authorize(Payment payment) {
        String customer = payment.customerRef() == null ? "" : payment.customerRef().toLowerCase(Locale.ROOT);
        if (customer.contains("decline")) {
            return new Declined("card_declined");
        }
        if (payment.amount() > maxAmount) {
            return new Declined("amount_over_limit");
        }
        return new Approved(processorRef(payment.id()));
    }
}
