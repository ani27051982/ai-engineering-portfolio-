package dev.akdubey.regrag.text;

import java.util.Set;

/**
 * Generic question words (stemmed) that the evidence gate leaves out of a question's support share: "how long",
 * "how often", "what happens" say what kind of answer is wanted, not which section holds it. They still take part
 * in retrieval. Kept identical to {@code QUESTION_WORDS} in the Python build ({@code data/SPEC.md}).
 *
 * @author Animesh Kumar Dubey
 */
public final class QuestionWords {

    private static final Set<String> WORDS = Set.of((
            "long often quickly soon many much happen take place make get given need used held put look most "
                    + "once time frame back").split(" "));

    private QuestionWords() {
    }

    public static boolean contains(String term) {
        return WORDS.contains(term);
    }
}
