package dev.frauddecisioning.review;

import dev.frauddecisioning.decision.Decision;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * A transaction in the REVIEW band waiting for, or resolved by, an analyst. The id is the transaction id.
 *
 * @author Animesh Kumar Dubey
 */
public record ReviewCase(
        String id,
        String accountId,
        BigDecimal amount,
        String currency,
        Double score,
        List<String> reasons,
        Instant createdAt,
        Status status,
        Decision outcome,
        String note,
        Instant resolvedAt) {

    public enum Status {
        PENDING,
        RESOLVED
    }

    ReviewCase resolve(Decision outcome, String note, Instant at) {
        return new ReviewCase(id, accountId, amount, currency, score, reasons, createdAt,
                Status.RESOLVED, outcome, note, at);
    }
}
