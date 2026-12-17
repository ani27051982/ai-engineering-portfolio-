package dev.akdubey.regrag.pipeline;

/**
 * A citation in an answer: the section of the document version it points to, the chunk, and the sentence of
 * that chunk that supports the answer.
 *
 * @author Animesh Kumar Dubey
 */
public record Citation(String docId, String version, String section, String chunkId, String quote) {

    /** The inline marker written after the sentence, e.g. {@code [kyc-cdd-policy §3.2]}. */
    public String marker() {
        return docId + " §" + section;
    }
}
