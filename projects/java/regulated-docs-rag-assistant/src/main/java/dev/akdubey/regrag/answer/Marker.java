package dev.akdubey.regrag.answer;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * An inline citation marker {@code [doc_id §section]}, e.g. {@code [kyc-cdd-policy §3.2]}. It names a section of a
 * document; the checker resolves it to the retrieved chunk(s) of that section, so a marker for a section that was
 * not retrieved is invalid.
 *
 * @author Animesh Kumar Dubey
 */
public record Marker(String docId, String section) {

    /** Matches one marker anywhere in a text; group 1 is the doc id, group 2 the section number. */
    public static final Pattern PATTERN = Pattern.compile("\\[([a-z0-9][a-z0-9-]*)\\s*\u00a7\\s*(\\d+(?:\\.\\d+)*)\\]");

    public String render() {
        return "[" + docId + " \u00a7" + section + "]";
    }

    /** Parses a string that is exactly one marker (surrounding blanks allowed). */
    public static Optional<Marker> parse(String text) {
        Matcher m = PATTERN.matcher(text.strip());
        return m.matches() ? Optional.of(new Marker(m.group(1), m.group(2))) : Optional.empty();
    }

    /** Removes every marker from a text (a model sometimes writes them inline as well as in its list). */
    public static String strip(String text) {
        return PATTERN.matcher(text).replaceAll("").strip();
    }
}
