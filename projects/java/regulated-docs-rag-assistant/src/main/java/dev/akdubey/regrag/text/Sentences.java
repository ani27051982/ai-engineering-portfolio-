package dev.akdubey.regrag.text;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Sentence splitting as the shared specification defines it: paragraphs split on blank lines, markdown list
 * items ({@code - } or {@code * }) are sentences of their own, otherwise a sentence ends at {@code . ! ?}
 * followed by whitespace and an upper case letter or a digit. The corpus avoids abbreviations with full stops,
 * so this simple rule is exact on it.
 *
 * @author Animesh Kumar Dubey
 */
public final class Sentences {

    private static final Pattern PARAGRAPH = Pattern.compile("\\n\\s*\\n");
    private static final Pattern SENTENCE_END = Pattern.compile("(?<=[.!?])\\s+(?=[A-Z0-9])");
    private static final Pattern SPACES = Pattern.compile("\\s+");

    private Sentences() {
    }

    public static List<String> split(String text) {
        List<String> out = new ArrayList<>();
        for (String paragraph : PARAGRAPH.split(text.strip())) {
            List<String> items = new ArrayList<>();
            List<String> current = new ArrayList<>();
            for (String raw : paragraph.split("\\R")) {
                String line = raw.strip();
                if (line.isEmpty()) {
                    continue;
                }
                if (line.startsWith("- ") || line.startsWith("* ")) {
                    if (!current.isEmpty()) {
                        items.add(String.join(" ", current));
                    }
                    current = new ArrayList<>(List.of(line.substring(2).strip()));
                } else {
                    current.add(line);
                }
            }
            if (!current.isEmpty()) {
                items.add(String.join(" ", current));
            }
            for (String item : items) {
                for (String sentence : SENTENCE_END.split(SPACES.matcher(item).replaceAll(" ").strip())) {
                    if (!sentence.isEmpty()) {
                        out.add(sentence);
                    }
                }
            }
        }
        return out;
    }

    /** Words separated by whitespace, the unit of the chunk size limit. */
    public static int wordCount(String text) {
        String t = text.strip();
        return t.isEmpty() ? 0 : t.split("\\s+").length;
    }
}
