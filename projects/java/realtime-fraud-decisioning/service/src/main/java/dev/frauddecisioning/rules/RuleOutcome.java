package dev.frauddecisioning.rules;

import dev.frauddecisioning.decision.Decision;
import java.util.List;

public record RuleOutcome(Decision decision, List<String> reasons) {
}
