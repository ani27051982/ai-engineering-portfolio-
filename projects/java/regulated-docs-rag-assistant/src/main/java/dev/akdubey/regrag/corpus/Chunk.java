package dev.akdubey.regrag.corpus;

import java.time.LocalDate;

/**
 * A retrievable piece of one section of one document version. The id is {@code doc_id:version:section:n}, so a
 * citation can always be traced back to a section of a specific version.
 *
 * @param chunkId        {@code doc_id:version:section:n}
 * @param n              position of the chunk inside its section, from 1
 * @param effectiveDate  the effective date of the document version (used by the as-of filter)
 * @author Animesh Kumar Dubey
 */
public record Chunk(
        String chunkId,
        String docId,
        String version,
        String section,
        int n,
        String title,
        String sectionHeading,
        String text,
        LocalDate effectiveDate) {

    public static String id(String docId, String version, String section, int n) {
        return docId + ":" + version + ":" + section + ":" + n;
    }

    /** {@code doc_id:version:section}: the citable unit. */
    public String sectionKey() {
        return docId + ":" + version + ":" + section;
    }

    /**
     * The text the retrievers index: {@code title + " " + section + " " + heading + " " + text}, so a question
     * that names the topic ("call recordings") finds the section even when the body does not repeat it.
     */
    public String indexText() {
        return title + " " + section + " " + sectionHeading + " " + text;
    }

    /** {@code doc_id:version} of the document version this chunk belongs to. */
    public String versionKey() {
        return docId + ":" + version;
    }
}
