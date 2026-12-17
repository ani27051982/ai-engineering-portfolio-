package dev.frauddecisioning.rules;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.rules;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.features.FeatureSnapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests for the rules engine: hard rules, score bands, threshold order and the
 * rules-only fallback.
 *
 * @author Animesh Kumar Dubey
 */
class RulesEngineTest {

    private final RulesEngine engine = new RulesEngine(rules(), 0.30, 0.80);

    @Test
    void blockedCountryIsAHardRule() {
        assertThat(engine.hardRuleHits(tx("t1", "a1", "10.00", "grocery", "KP", "d1", T0)))
                .containsExactly(RulesEngine.BLOCKED_COUNTRY);
        assertThat(engine.hardRuleHits(tx("t2", "a1", "10.00", "grocery", "ir", "d1", T0)))
                .containsExactly(RulesEngine.BLOCKED_COUNTRY);
    }

    @Test
    void amountOverLimitIsAHardRuleButTheLimitItselfIsAllowed() {
        assertThat(engine.hardRuleHits(tx("t1", "a1", "10000.01", T0))).containsExactly(RulesEngine.AMOUNT_OVER_LIMIT);
        assertThat(engine.hardRuleHits(tx("t2", "a1", "10000.00", T0))).isEmpty();
    }

    @Test
    void bothHardRulesCanFireTogether() {
        assertThat(engine.hardRuleHits(tx("t1", "a1", "50000", "travel", "SY", "d1", T0)))
                .containsExactlyInAnyOrder(RulesEngine.BLOCKED_COUNTRY, RulesEngine.AMOUNT_OVER_LIMIT);
    }

    @ParameterizedTest
    @CsvSource({
            "0.00, APPROVE",
            "0.2999, APPROVE",
            "0.30, REVIEW",
            "0.79, REVIEW",
            "0.80, DECLINE",
            "1.00, DECLINE"
    })
    void scoreMapsToDecisionBands(double score, Decision expected) {
        assertThat(engine.mapScore(score)).isEqualTo(expected);
    }

    @Test
    void rejectsThresholdsInTheWrongOrder() {
        assertThatThrownBy(() -> new RulesEngine(rules(), 0.9, 0.5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RulesEngine(rules(), 0.0, 0.5)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fallbackApprovesQuietTransactions() {
        RuleOutcome outcome = engine.fallback(tx("t1", "a1", "25.00", T0), FeatureSnapshot.empty());
        assertThat(outcome.decision()).isEqualTo(Decision.APPROVE);
        assertThat(outcome.reasons()).isEmpty();
    }

    @Test
    void fallbackSendsRiskySignalsToReview() {
        FeatureSnapshot busy = new FeatureSnapshot(6, 600, 8, 900, true, true, false);
        RuleOutcome outcome = engine.fallback(tx("t1", "a1", "2500.00", T0), busy);
        assertThat(outcome.decision()).isEqualTo(Decision.REVIEW);
        assertThat(outcome.reasons()).containsExactly(
                "FALLBACK_HIGH_AMOUNT", "FALLBACK_VELOCITY_1H", "FALLBACK_NEW_DEVICE_AND_COUNTRY");
    }

    @Test
    void fallbackStillAppliesHardRules() {
        RuleOutcome outcome = engine.fallback(tx("t1", "a1", "5.00", "grocery", "KP", "d", T0), FeatureSnapshot.empty());
        assertThat(outcome.decision()).isEqualTo(Decision.DECLINE);
        assertThat(outcome.reasons()).containsExactly(RulesEngine.BLOCKED_COUNTRY);
    }
}
