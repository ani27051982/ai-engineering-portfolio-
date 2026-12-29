package dev.akdubey.llmobs.evals;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The text rules of {@code config/evaluators.yaml}: content words (unique lower-case {@code [a-z0-9]+} tokens of at
 * least 3 characters that are not stopwords) and refusal detection (any refusal phrase in the lower-cased text, a
 * curly apostrophe counting as a straight one).
 *
 * @author Animesh Kumar Dubey
 */
public final class TextWords {

    private static final Pattern TOKEN = Pattern.compile("[a-z0-9]+");

    private TextWords() {
    }

    public static Set<String> contentWords(String text, Set<String> stopwords) {
        Set<String> out = new LinkedHashSet<>();
        if (text == null) {
            return out;
        }
        Matcher m = TOKEN.matcher(text.toLowerCase(Locale.ROOT));
        while (m.find()) {
            String w = m.group();
            if (w.length() >= 3 && !stopwords.contains(w)) {
                out.add(w);
            }
        }
        return out;
    }

    public static boolean isRefusal(String text, List<String> phrases) {
        if (text == null) {
            return false;
        }
        String lower = text.toLowerCase(Locale.ROOT).replace('\u2019', '\'');
        return phrases.stream().anyMatch(lower::contains);
    }
}
