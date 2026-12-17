package dev.frauddecisioning.rules;

import dev.frauddecisioning.decision.Decision;
import java.util.List;

/**
 * Record holding the decision a rule evaluation reached and the reason codes
 * behind it.
 *
 * @author Animesh Kumar Dubey
 */
public record RuleOutcome(Decision decision, List<String> reasons) {
}
