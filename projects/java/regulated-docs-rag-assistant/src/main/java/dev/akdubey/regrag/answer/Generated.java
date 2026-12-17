package dev.akdubey.regrag.answer;

import dev.akdubey.regrag.policy.RefusalReason;
import java.util.List;

/**
 * What a generator returned: cited sentences, or a refusal of its own (the model found no answer in the sources:
 * {@code NO_EVIDENCE}; the model failed or its output was malformed: {@code UNSUPPORTED_ANSWER}). Malformed output
 * is never shown to anyone.
 *
 * @param detail short explanation for logs and the audit; never contains the question or model output
 * @author Animesh Kumar Dubey
 */
public record Generated(List<AnswerSentence> sentences, RefusalReason refusal, String detail) {

    public Generated {
        sentences = List.copyOf(sentences);
    }

    public static Generated of(List<AnswerSentence> sentences) {
        return new Generated(sentences, null, null);
    }

    public static Generated refuse(RefusalReason reason, String detail) {
        return new Generated(List.of(), reason, detail);
    }
}
