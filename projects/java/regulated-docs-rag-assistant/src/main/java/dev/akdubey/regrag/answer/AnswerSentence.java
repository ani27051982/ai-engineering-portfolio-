package dev.akdubey.regrag.answer;

import java.util.List;
import java.util.stream.Collectors;

/**
 * One sentence of an answer as the generator wrote it, with the citation markers it carries.
 *
 * @author Animesh Kumar Dubey
 */
public record AnswerSentence(String text, List<Marker> markers) {

    public AnswerSentence {
        markers = List.copyOf(markers);
    }

    /** The sentence followed by its markers, e.g. {@code Reviews happen yearly. [kyc-cdd-policy §3.2]}. */
    public String render() {
        String body = text.stripTrailing();
        return markers.isEmpty() ? body
                : body + " " + markers.stream().map(Marker::render).collect(Collectors.joining());
    }
}
