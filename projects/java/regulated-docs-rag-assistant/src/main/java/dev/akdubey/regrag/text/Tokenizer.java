package dev.akdubey.regrag.text;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The one tokenizer shared by BM25, the hashing embedder, the guards, the citation checker and the eval. It
 * follows the shared specification in {@code data/SPEC.md} exactly, so this Java build and the Python build
 * produce the same terms, the same BM25 scores and the same stand-in vectors on the same corpus: lower case,
 * split on every character that is not {@code a-z} or {@code 0-9}, drop stopwords, then strip a plural.
 *
 * @author Animesh Kumar Dubey
 */
public final class Tokenizer {

    private static final Pattern TOKEN = Pattern.compile("[a-z0-9]+");

    private Tokenizer() {
    }

    /** Every lowercase alphanumeric word, stopwords included, in order. */
    public static List<String> words(String text) {
        List<String> out = new ArrayList<>();
        Matcher m = TOKEN.matcher(text.toLowerCase(Locale.ROOT));
        while (m.find()) {
            out.add(m.group());
        }
        return out;
    }

    /** Terms in order, with repeats: stopwords removed, plurals folded. */
    public static List<String> terms(String text) {
        List<String> out = new ArrayList<>();
        for (String w : words(text)) {
            if (!Stopwords.contains(w)) {
                out.add(stem(w));
            }
        }
        return out;
    }

    /** Distinct terms in first-seen order. */
    public static Set<String> termSet(String text) {
        return new LinkedHashSet<>(terms(text));
    }

    /**
     * Strips a plural: "policies" to "policy", "days" to "day"; "business", "status" and "analysis" stay.
     * A token longer than 4 characters ending in {@code ies} becomes {@code ...y}; a token longer than 3
     * ending in {@code s} but not {@code ss}, {@code us} or {@code is} loses the {@code s}.
     */
    public static String stem(String w) {
        int n = w.length();
        if (n > 4 && w.endsWith("ies")) {
            return w.substring(0, n - 3) + "y";
        }
        if (n > 3 && w.endsWith("s") && !w.endsWith("ss") && !w.endsWith("us") && !w.endsWith("is")) {
            return w.substring(0, n - 1);
        }
        return w;
    }

    /** Case and whitespace folded question, used for cache keys. */
    public static String normaliseQuestion(String question) {
        return question.strip().toLowerCase(Locale.ROOT).replaceAll("\\s+", " ");
    }
}
