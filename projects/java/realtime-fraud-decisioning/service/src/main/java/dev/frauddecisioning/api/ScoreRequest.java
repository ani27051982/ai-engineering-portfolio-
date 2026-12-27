package dev.frauddecisioning.api;

import dev.frauddecisioning.decision.Transaction;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PastOrPresent;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Locale;

/**
 * Validated request body for scoring a transaction, with a conversion to the
 * normalised Transaction. The clock may be {@link dev.frauddecisioning.features.FeatureStore#MAX_CLOCK_SKEW} behind
 * the sender's before a timestamp counts as in the future (see DecisioningConfig).
 *
 * @author Animesh Kumar Dubey
 */
public record ScoreRequest(
        @NotBlank @Size(max = 64) @Pattern(regexp = ID, message = ID_MESSAGE) String transactionId,
        @NotBlank @Size(max = 64) @Pattern(regexp = ID, message = ID_MESSAGE) String accountId,
        @NotNull @DecimalMin(value = "0.01") @Digits(integer = 12, fraction = 2) BigDecimal amount,
        @NotBlank @Pattern(regexp = "[A-Za-z]{3}", message = "must be an ISO 4217 code") String currency,
        @NotBlank @Size(max = 32) @Pattern(regexp = PRINTABLE, message = PRINTABLE_MESSAGE) String merchantCategory,
        @NotBlank @Pattern(regexp = "[A-Za-z]{2}", message = "must be an ISO 3166 alpha 2 code") String country,
        @NotBlank @Size(max = 128) @Pattern(regexp = PRINTABLE, message = PRINTABLE_MESSAGE) String deviceId,
        @NotNull @PastOrPresent(message = "must not be in the future") Instant timestamp) {

    /** Both ids are path segments of other endpoints, where a slash or a lone dot cannot arrive. */
    private static final String ID = "[A-Za-z0-9][A-Za-z0-9._:-]*";
    private static final String ID_MESSAGE =
            "must start with a letter or digit and hold only letters, digits, '.', '_', ':' and '-'";
    private static final String PRINTABLE = "[^\\p{Cntrl}\\p{Cs}]*";
    private static final String PRINTABLE_MESSAGE = "must not contain control characters or half a surrogate pair";

    /** A date this old is a client's mistake, and Postgres cannot keep the oldest ones; unreadable like a non-date. */
    public ScoreRequest {
        if (timestamp != null && timestamp.isBefore(Instant.EPOCH)) {
            throw new IllegalArgumentException("timestamp is before 1970");
        }
    }

    Transaction toTransaction() {
        return new Transaction(transactionId, accountId, amount, currency.toUpperCase(Locale.ROOT),
                merchantCategory.trim().toLowerCase(Locale.ROOT), country.toUpperCase(Locale.ROOT), deviceId,
                timestamp);
    }
}
