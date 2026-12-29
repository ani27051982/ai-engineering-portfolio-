package dev.akdubey.llmobs.evals;

/**
 * The judge's provider did not give a usable answer (connection, timeout, HTTP error, cut-off or refused reply). It
 * says nothing about the judged completion, so no verdict is stored.
 *
 * @author Animesh Kumar Dubey
 */
public class JudgeUnavailableException extends RuntimeException {

    public JudgeUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
