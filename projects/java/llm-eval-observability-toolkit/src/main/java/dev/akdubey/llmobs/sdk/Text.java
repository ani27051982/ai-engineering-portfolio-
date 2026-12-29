package dev.akdubey.llmobs.sdk;

/**
 * Text that every hop can carry: a NUL character is refused by Postgres and an unpaired surrogate has no UTF-8 form.
 *
 * @author Animesh Kumar Dubey
 */
public final class Text {

    private static final char REPLACEMENT = '\uFFFD';

    private Text() {
    }

    /** What makes the text unstorable, or null when it is fine. */
    public static String unstorable(String text) {
        int i = firstBad(text, 0);
        return i < 0 ? null : text.charAt(i) == 0 ? "a NUL character" : "an unpaired surrogate";
    }

    /** The text with every NUL and unpaired surrogate replaced by U+FFFD. */
    public static String storable(String text) {
        int i = text == null ? -1 : firstBad(text, 0);
        if (i < 0) {
            return text;
        }
        StringBuilder sb = new StringBuilder(text);
        for (; i >= 0; i = firstBad(sb, i + 1)) {
            sb.setCharAt(i, REPLACEMENT);
        }
        return sb.toString();
    }

    /** At most {@code max} characters, never ending in half a surrogate pair. */
    public static String cut(String text, int max) {
        if (text == null || text.length() <= max) {
            return text;
        }
        return text.substring(0, Character.isHighSurrogate(text.charAt(max - 1)) ? max - 1 : max);
    }

    private static int firstBad(CharSequence text, int from) {
        for (int i = from; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == 0) {
                return i;
            }
            if (Character.isHighSurrogate(c) && i + 1 < text.length() && Character.isLowSurrogate(text.charAt(i + 1))) {
                i++;
            } else if (Character.isSurrogate(c)) {
                return i;
            }
        }
        return -1;
    }
}
