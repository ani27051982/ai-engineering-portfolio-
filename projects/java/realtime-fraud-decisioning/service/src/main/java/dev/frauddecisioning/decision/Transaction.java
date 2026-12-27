package dev.frauddecisioning.decision;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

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

    /** The amount as the stores keep it: two decimals, so 42.5 and 42.50 are the same amount everywhere. */
    public String amountText() {
        return amount.setScale(2, RoundingMode.HALF_UP).toPlainString();
    }

    /** Short digest of every field: equal for a retry with the same body, different for any other transaction. */
    public String fingerprint() {
        String all = String.join("\n", transactionId, accountId, amountText(), currency, merchantCategory, country,
                deviceId, timestamp.toString());
        return UUID.nameUUIDFromBytes(all.getBytes(StandardCharsets.UTF_8)).toString();
    }

    /** True for the same transaction read back from Postgres, which keeps timestamps to the microsecond. */
    public boolean sameAs(Transaction other) {
        return transactionId.equals(other.transactionId) && accountId.equals(other.accountId)
                && amount.compareTo(other.amount) == 0 && currency.equals(other.currency)
                && merchantCategory.equals(other.merchantCategory) && country.equals(other.country)
                && deviceId.equals(other.deviceId)
                && Duration.between(timestamp, other.timestamp).abs().compareTo(Duration.ofNanos(1_000)) < 0;
    }
}
