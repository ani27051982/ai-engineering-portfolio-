package dev.akdubey.ledger.ledger;

import dev.akdubey.ledger.error.LedgerException;
import java.util.Arrays;
import java.util.Locale;

/**
 * The ISO 4217 currencies the ledger supports. Amounts are always integer minor units; all four have two minor
 * digits, so 1050 means 10.50.
 *
 * @author Animesh Kumar Dubey
 */
public enum CurrencyCode {
    USD, EUR, INR, GBP;

    /** Parses a code such as "usd" or "USD"; anything else is a validation error naming the supported set. */
    public static CurrencyCode parse(String value) {
        if (value != null) {
            String v = value.strip().toUpperCase(Locale.ROOT);
            for (CurrencyCode c : values()) {
                if (c.name().equals(v)) {
                    return c;
                }
            }
        }
        throw LedgerException.validation("currency must be one of " + Arrays.toString(values()) + ", got '"
                + value + "'");
    }
}
