package dev.akdubey.regrag.citation;

import dev.akdubey.regrag.answer.Marker;
import java.util.List;

/**
 * The verdict of the citation checker on one answer sentence.
 *
 * @param validChunkIds      retrieved chunks that the sentence's markers name
 * @param supportingChunkIds those of them that support the sentence (overlap at or above the threshold)
 * @param bestOverlap        the highest overlap with any valid chunk (0 to 1)
 * @param issue              null when supported, else {@code no_citation}, {@code citation_not_retrieved} or
 *                           {@code not_supported}
 * @author Animesh Kumar Dubey
 */
public record SentenceCheck(
        String text,
        List<Marker> markers,
        boolean supported,
        List<String> validChunkIds,
        List<String> supportingChunkIds,
        double bestOverlap,
        String issue) {

    public SentenceCheck {
        markers = List.copyOf(markers);
        validChunkIds = List.copyOf(validChunkIds);
        supportingChunkIds = List.copyOf(supportingChunkIds);
    }

    /**
     * The sentence as the reader gets it: only the markers whose chunk supports it. A marker for a section that was
     * not retrieved, or that says something else, would be an invented citation next to a checked one.
     */
    public SentenceCheck withSupportingMarkersOnly() {
        List<Marker> good = markers.stream().distinct().filter(m -> supportingChunkIds.stream()
                .anyMatch(id -> id.startsWith(m.docId() + ":") && id.split(":")[2].equals(m.section()))).toList();
        return new SentenceCheck(text, good, supported, supportingChunkIds, supportingChunkIds, bestOverlap, issue);
    }
}
