package dev.frauddecisioning.decision;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * A card transaction as seen by the decisioning pipeline. Amounts are treated as one currency;
 * this reference build does no FX conversion.
 *
 * @author Animesh Kumar Dubey
 */
public record Transaction(
        String transactionId,
        String accountId,
        BigDecimal amount,
        String currency,
        String merchantCategory,
        String country,
        String deviceId,
        Instant timestamp) {
}
