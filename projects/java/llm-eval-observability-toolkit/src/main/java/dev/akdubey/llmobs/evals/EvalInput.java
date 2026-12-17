package dev.akdubey.llmobs.evals;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/**
 * Everything the evaluators look at for one llm call. {@code documents} is null when the call did no retrieval
 * and empty when retrieval found nothing. {@code expected} is the dataset item's expected block in offline runs and
 * null online.
 *
 * @author Animesh Kumar Dubey
 */
public record EvalInput(String route, String prompt, String completion, List<String> documents, double durationMs,
                        long redactionsCompletion, boolean expectRefusal, JsonNode expected) {
}
