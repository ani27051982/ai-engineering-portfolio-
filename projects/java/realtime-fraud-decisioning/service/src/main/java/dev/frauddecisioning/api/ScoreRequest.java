package dev.frauddecisioning.api;

import dev.frauddecisioning.decision.Transaction;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Locale;

/**
 * Validated request body for scoring a transaction, with a conversion to the
 * normalised Transaction.
 *
 * @author Animesh Kumar Dubey
 */
public record ScoreRequest(
        @NotBlank @Size(max = 64) String transactionId,
        @NotBlank @Size(max = 64) String accountId,
        @NotNull @DecimalMin(value = "0.01") @Digits(integer = 12, fraction = 2) BigDecimal amount,
        @NotBlank @Pattern(regexp = "[A-Za-z]{3}", message = "must be an ISO 4217 code") String currency,
        @NotBlank @Size(max = 32) String merchantCategory,
        @NotBlank @Pattern(regexp = "[A-Za-z]{2}", message = "must be an ISO 3166 alpha 2 code") String country,
        @NotBlank @Size(max = 128) String deviceId,
        @NotNull Instant timestamp) {

    Transaction toTransaction() {
        return new Transaction(transactionId, accountId, amount, currency.toUpperCase(Locale.ROOT),
                merchantCategory.trim().toLowerCase(Locale.ROOT), country.toUpperCase(Locale.ROOT), deviceId,
                timestamp);
    }
}
