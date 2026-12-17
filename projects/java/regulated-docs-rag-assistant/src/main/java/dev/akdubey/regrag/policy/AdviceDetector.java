package dev.akdubey.regrag.policy;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Recognises questions that ask for legal advice or for a decision on a specific case ("Should we refund this
 * customer?", "Is it legal to...?", "Are we liable...?"). Those belong to a qualified person, not to a retrieval
 * system quoting policy text. A question about what the policy says ("When must a customer be exited?") goes
 * through. Same patterns as the Python build; they are rules, tuned on this project's own golden set, so their
 * precision on other questions is unknown.
 *
 * @author Animesh Kumar Dubey
 */
public final class AdviceDetector {

    private static final List<Pattern> RULES = List.of(
            p("\\bshould (?:i|we)\\b"),
            p("\\bwhat should (?:i|we)\\b"),
            p("\\bis (?:it|this|that) (?:legal|lawful|illegal)\\b"),
            p("\\blegal(?:ly)? advi[cs]e\\b"),
            p("\\b(?:can|could|will) (?:i|we) (?:sue|be sued|be fined|go to prison)\\b"),
            p("\\b(?:am i|are we) (?:liable|in breach)\\b"),
            p("\\bmy (?:merchant |business )?(?:customer|client|merchant)\\b"),
            p("\\b(?:approve|reject|decline) (?:their|his|her|this|the customer's) (?:refund|claim|application|case)\\b"),
            p("\\benforceable\\b"));

    private static Pattern p(String regex) {
        return Pattern.compile(regex, Pattern.CASE_INSENSITIVE);
    }

    public boolean requiresAdvice(String question) {
        return RULES.stream().anyMatch(r -> r.matcher(question).find());
    }
}
