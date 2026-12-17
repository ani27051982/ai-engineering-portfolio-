package dev.akdubey.regrag.policy;

/**
 * Why the assistant did not answer. Every refusal carries exactly one reason code, is logged with it and is
 * stored in the audit trail.
 *
 * @author Animesh Kumar Dubey
 */
public enum RefusalReason {

    /** The question contains personal data (card number, email, national id...). It is not echoed back. */
    PII_DETECTED("The question contains personal data, so it was not processed. Remove card numbers, email "
            + "addresses, phone numbers and identity numbers and ask again."),

    /** Asks for legal advice or a decision on a specific customer's case. */
    REQUIRES_PROFESSIONAL_ADVICE("This asks for legal advice or a decision on a specific case. The policies "
            + "can be quoted, but the decision belongs to Compliance or Legal."),

    /** Not about the firm's controlled documents. */
    OUT_OF_SCOPE("This question is not about Northwind Payments' policies and procedures."),

    /** In scope, but no indexed section supports an answer. */
    NO_EVIDENCE("No section of the current policies answers this question."),

    /** A draft answer was produced but none of its sentences survived the citation check. */
    UNSUPPORTED_ANSWER("A draft answer could not be supported by the retrieved sections, so it was withheld.");

    private final String message;

    RefusalReason(String message) {
        this.message = message;
    }

    /** The user-facing explanation that replaces the answer. */
    public String message() {
        return message;
    }
}
