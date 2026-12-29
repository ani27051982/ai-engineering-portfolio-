package dev.akdubey.llmobs.store;

/**
 * How many verdicts an evaluator gave, and how many passed, for one app, route and model in a window.
 *
 * @author Animesh Kumar Dubey
 */
public record EvalCount(String evaluator, String app, String route, String model, long total, long passed) {
}
