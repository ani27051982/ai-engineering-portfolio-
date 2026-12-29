package dev.akdubey.regrag.policy;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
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
    void personalDataNextToOtherTextIsFoundWithNothingOfItLeft() {
        Map<String, String> found = new java.util.LinkedHashMap<>();
        found.put("card 4111 1111 1111 1111 12/27 reviewed?", "4111");
        found.put("customer 12345 4111 1111 1111 1111 reviewed?", "4111");
        found.put("4111111111111111 123", "4111");
        found.put("card 4111.1111.1111.1111?", "4111");
        found.put("ref 7 4111-1111-1111-1111", "4111");
        found.put("owner of gb82 west 1234 5698 7654 32 reviewed?", "1234");
        found.put("AT61 1904 3002 3457 3201 from the account", "1904");
        found.put("BE71 0961 2345 6769 that was closed", "0961");
        found.put("id42 GB82 WEST 1234 5698 7654 32", "WEST");
        found.put("Call (020) 7946 0958", "7946");
        found.put("+442079460958 202501", "4420");
        found.put("Has AB-12-34-56-C passed?", "12-34");
        found.forEach((text, part) -> {
            PiiDetector.Finding f = pii.detect(text);
            assertThat(f.found()).as(text).isTrue();
            assertThat(f.redacted()).as(text).doesNotContain(part);
        });
        assertThat(pii.detect("card 4111 1111 1111 1111 12/27").kinds()).containsExactly("CARD_NUMBER");
        for (String text : List.of("section 4.2 of the 2025 policy", "4111 1111 1111 1112", "order 1234567890123456",
                "EU27 rules must have been met", "from 2024-06-01 to 2025-01-15")) {
            assertThat(pii.detect(text).found()).as(text).isFalse();
        }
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
