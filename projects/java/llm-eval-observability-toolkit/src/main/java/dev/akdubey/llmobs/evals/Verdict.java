package dev.akdubey.llmobs.evals;

/**
 * What one evaluator decided about one completion: pass or fail, an optional score and a short reason.
 *
 * @author Animesh Kumar Dubey
 */
public record Verdict(boolean passed, Double score, String reason) {
}
