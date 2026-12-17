package dev.akdubey.regrag.corpus;

/**
 * A document that cannot be ingested: missing or invalid front matter, or a version clash.
 *
 * @author Animesh Kumar Dubey
 */
public class CorpusException extends RuntimeException {

    public CorpusException(String message) {
        super(message);
    }
}
