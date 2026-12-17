package dev.akdubey.regrag.text;

import java.util.Set;

/**
 * The stopword list of the shared specification ({@code data/SPEC.md}): function words and question words,
 * which carry no evidence about which section answers a question. Kept identical to the Python build.
 *
 * @author Animesh Kumar Dubey
 */
public final class Stopwords {

    private static final Set<String> WORDS = Set.of((
            "a an and are as at be been but by can could did do does for from had has have how i if in into is it "
                    + "its may me might must my no not of on or our shall should so such than that the their them "
                    + "then there these they this those to was we were what when where which who whom why will "
                    + "with would you your about after before any all also each other per within without")
            .split(" "));

    private Stopwords() {
    }

    public static boolean contains(String word) {
        return WORDS.contains(word);
    }
}
