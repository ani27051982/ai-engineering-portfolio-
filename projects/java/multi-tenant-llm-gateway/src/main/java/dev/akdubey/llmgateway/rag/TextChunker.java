package dev.akdubey.llmgateway.rag;

import java.util.ArrayList;
import java.util.List;

/** Splits text on paragraph and sentence boundaries into chunks of at most {@code maxChars}.
 *
 * @author Animesh Kumar Dubey
 */
public final class TextChunker {

    private TextChunker() {
    }

    public static List<String> chunk(String text, int maxChars) {
        List<String> chunks = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        for (String sentence : text.split("(?<=[.!?])\\s+|\\n\\s*\\n")) {
            String s = sentence.strip();
            if (s.isEmpty()) {
                continue;
            }
            if (current.length() > 0 && current.length() + s.length() + 1 > maxChars) {
                chunks.add(current.toString());
                current.setLength(0);
            }
            while (s.length() > maxChars) {
                chunks.add(s.substring(0, maxChars));
                s = s.substring(maxChars);
            }
            if (current.length() > 0) {
                current.append(' ');
            }
            current.append(s);
        }
        if (current.length() > 0) {
            chunks.add(current.toString());
        }
        return chunks;
    }
}
