package dev.akdubey.regrag.policy;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Personal data detection and redaction, the professional advice rules and the scope lexicon.
 *
 * @author Animesh Kumar Dubey
 */
class PolicyTest {

    private final PiiDetector pii = new PiiDetector();

    @Test
    void luhnValidCardNumbersAreFoundAndRedactedButOtherNumbersAreNot() {
        PiiDetector.Finding f = pii.detect("Why was the card 4539 1488 0343 6467 declined?");
        assertThat(f.kinds()).containsExactly("CARD_NUMBER");
        assertThat(f.redacted()).isEqualTo("Why was the card [REDACTED:CARD_NUMBER] declined?");
        assertThat(pii.detect("Why was card 4539 1488 0343 6468 declined?").found()).isFalse(); // Luhn fails
        assertThat(pii.detect("What does section 4.2 of the 2025 policy say about 30 days?").found()).isFalse();
    }

    @Test
    void emailNationalInsuranceIbanAndPhoneAreFound() {
        assertThat(pii.detect("Contact jane.doe@example.org please").kinds()).containsExactly("EMAIL");
        assertThat(pii.detect("Has QQ 12 34 56 C passed the check?").kinds()).containsExactly("NATIONAL_ID");
        assertThat(pii.detect("Who owns GB82 WEST 1234 5698 7654 32?").kinds()).containsExactly("IBAN");
        assertThat(pii.detect("Who owns GB82 WEST 1234 5698 7654 33?").kinds()).doesNotContain("IBAN");
        assertThat(pii.detect("Call +44 20 7946 0958 about it").kinds()).containsExactly("PHONE");
        assertThat(pii.detect("Call 020 7946 0958 about it").kinds()).containsExactly("PHONE");
        PiiDetector.Finding two = pii.detect("Email a@b.co and card 4539148803436467");
        assertThat(two.kinds()).containsExactly("EMAIL", "CARD_NUMBER");
        assertThat(two.redacted()).doesNotContain("a@b.co").doesNotContain("4539");
    }

    @Test
    void ibanAndLuhnChecksAreExact() {
        assertThat(PiiDetector.ibanValid("GB82 WEST 1234 5698 7654 32")).isTrue();
        assertThat(PiiDetector.ibanValid("GB82")).isFalse();
        assertThat(PiiDetector.luhn("79927398713")).isTrue();
        assertThat(PiiDetector.luhn("79927398710")).isFalse();
    }

    @Test
    void adviceRulesCatchDecisionsAndLegalAdviceButNotPolicyQuestions() {
        AdviceDetector advice = new AdviceDetector();
        assertThat(advice.requiresAdvice("Should we file a suspicious activity report on this account?")).isTrue();
        assertThat(advice.requiresAdvice("Is it legal for us to refuse service?")).isTrue();
        assertThat(advice.requiresAdvice("Can you give me legal advice on the contract?")).isTrue();
        assertThat(advice.requiresAdvice("My merchant client is disputing a chargeback")).isTrue();
        assertThat(advice.requiresAdvice("Are we liable for the loss?")).isTrue();
        assertThat(advice.requiresAdvice("Is the clause enforceable?")).isTrue();
        assertThat(advice.requiresAdvice("When must a suspicious activity report be filed?")).isFalse();
        assertThat(advice.requiresAdvice("How often are high risk customers reviewed?")).isFalse();
    }

    @Test
    void scopeNeedsAtLeastOneDomainTerm() {
        ScopeGuard scope = new ScopeGuard();
        assertThat(scope.inScope("What is the capital of Australia?")).isFalse();
        assertThat(scope.inScope("Write a short poem about the sea.")).isFalse();
        assertThat(scope.inScope("How long are complaints records kept?")).isTrue();
        assertThat(ScopeGuard.DOMAIN_TERMS).contains("policy", "fund", "chargeback").doesNotContain("policies");
    }

    @Test
    void everyRefusalReasonHasAUserMessage() {
        for (RefusalReason r : RefusalReason.values()) {
            assertThat(r.message()).isNotBlank();
        }
    }
}
