package dev.frauddecisioning.review;

import dev.frauddecisioning.decision.Decision;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * A transaction in the REVIEW band waiting for, or resolved by, an analyst. The id is the transaction id.
 *
 * @param resolvedBy the name of who decided it; null while it waits and for cases from before there was a sign-in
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
        Instant resolvedAt,
        String resolvedBy) {

    public enum Status {
        PENDING,
        RESOLVED
    }

    ReviewCase resolve(Decision outcome, String note, Instant at, Reviewer by) {
        return new ReviewCase(id, accountId, amount, currency, score, reasons, createdAt,
                Status.RESOLVED, outcome, note, at, by.name());
    }
}
