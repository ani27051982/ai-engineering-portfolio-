package dev.akdubey.regrag.text;

import java.time.LocalDate;

/**
 * Checks on input that every store must be able to hold: Postgres refuses U+0000 in a text, half a surrogate pair has
 * no UTF-8 form, and a year outside 1900 to 9999 is a typing mistake that not every date type can keep.
 *
 * @author Animesh Kumar Dubey
 */
public final class Texts {

    private Texts() {
    }

    /** False when the text holds U+0000 or a surrogate without its other half. */
    public static boolean storable(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == 0) {
                return false;
            }
            if (Character.isHighSurrogate(c) && i + 1 < text.length() && Character.isLowSurrogate(text.charAt(i + 1))) {
                i++;
            } else if (Character.isSurrogate(c)) {
                return false;
            }
        }
        return true;
    }

    public static boolean supportedDate(LocalDate date) {
        return date.getYear() >= 1900 && date.getYear() <= 9999;
    }
}
