package dev.frauddecisioning.rules;

import dev.frauddecisioning.config.FraudProperties;
import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.features.FeatureSnapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Deterministic policy around the model:
 * <ul>
 *   <li>hard rules that always decline, whatever the score</li>
 *   <li>score bands: below review threshold approve, between review and decline review, above decline</li>
 *   <li>a rules only decision used when the model is unavailable</li>
 * </ul>
 *
 * @author Animesh Kumar Dubey
 */
public class RulesEngine {

    public static final String BLOCKED_COUNTRY = "BLOCKED_COUNTRY";
    public static final String AMOUNT_OVER_LIMIT = "AMOUNT_OVER_LIMIT";

    private final Set<String> blockedCountries;
    private final FraudProperties.Rules rules;
    private final double reviewThreshold;
    private final double declineThreshold;

    public RulesEngine(FraudProperties.Rules rules, double reviewThreshold, double declineThreshold) {
        if (!(reviewThreshold > 0 && reviewThreshold < declineThreshold && declineThreshold <= 1)) {
            throw new IllegalArgumentException("Need 0 < review (" + reviewThreshold
                    + ") < decline (" + declineThreshold + ") <= 1");
        }
        this.rules = rules;
        this.blockedCountries = rules.blockedCountries().stream()
                .map(c -> c.trim().toUpperCase(Locale.ROOT))
                .collect(Collectors.toUnmodifiableSet());
        this.reviewThreshold = reviewThreshold;
        this.declineThreshold = declineThreshold;
    }

    /** Reasons for hard declines; empty when no hard rule fires. */
    public List<String> hardRuleHits(Transaction tx) {
        List<String> hits = new ArrayList<>(2);
        if (tx.country() != null && blockedCountries.contains(tx.country().toUpperCase(Locale.ROOT))) {
            hits.add(BLOCKED_COUNTRY);
        }
        if (tx.amount().compareTo(rules.maxAmount()) > 0) {
            hits.add(AMOUNT_OVER_LIMIT);
        }
        return hits;
    }

    public Decision mapScore(double score) {
        if (score >= declineThreshold) {
            return Decision.DECLINE;
        }
        if (score >= reviewThreshold) {
            return Decision.REVIEW;
        }
        return Decision.APPROVE;
    }

    /**
     * Rules only decision for when the model cannot be used. Errs towards review rather than
     * approve on risky signals, since nothing scored the transaction.
     */
    public RuleOutcome fallback(Transaction tx, FeatureSnapshot snapshot) {
        List<String> hard = hardRuleHits(tx);
        if (!hard.isEmpty()) {
            return new RuleOutcome(Decision.DECLINE, hard);
        }
        List<String> reasons = new ArrayList<>();
        if (tx.amount().compareTo(rules.fallbackReviewAmount()) > 0) {
            reasons.add("FALLBACK_HIGH_AMOUNT");
        }
        if (snapshot.count1h() > rules.fallbackVelocity1hLimit()) {
            reasons.add("FALLBACK_VELOCITY_1H");
        }
        if (snapshot.deviceChange() && snapshot.countryMismatch()) {
            reasons.add("FALLBACK_NEW_DEVICE_AND_COUNTRY");
        }
        return new RuleOutcome(reasons.isEmpty() ? Decision.APPROVE : Decision.REVIEW, reasons);
    }

    public double reviewThreshold() {
        return reviewThreshold;
    }

    public double declineThreshold() {
        return declineThreshold;
    }
}
