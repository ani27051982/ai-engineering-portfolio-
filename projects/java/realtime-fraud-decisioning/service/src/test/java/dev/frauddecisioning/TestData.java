package dev.frauddecisioning;

import dev.frauddecisioning.config.FraudProperties;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.review.Reviewer;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Shared test data: a fixed start time, default rule settings and builders for
 * sample transactions.
 *
 * @author Animesh Kumar Dubey
 */
public final class TestData {

    public static final Reviewer REVIEWER = new Reviewer("id-of-anna", "anna");

    public static final Instant T0 = Instant.parse("2026-12-01T14:00:00Z");

    private TestData() {
    }

    public static FraudProperties.Rules rules() {
        return new FraudProperties.Rules(List.of("KP", "IR", "SY"), new BigDecimal("10000"),
                new BigDecimal("2000"), 5);
    }

    public static Transaction tx(String id, String account, String amount, Instant at) {
        return tx(id, account, amount, "grocery", "US", "dev-a", at);
    }

    public static Transaction tx(String id, String account, String amount, String category, String country,
                                 String device, Instant at) {
        return new Transaction(id, account, new BigDecimal(amount), "USD", category, country, device, at);
    }
}
