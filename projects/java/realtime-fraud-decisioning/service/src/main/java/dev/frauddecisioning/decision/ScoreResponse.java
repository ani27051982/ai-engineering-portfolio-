package dev.frauddecisioning.decision;

import java.util.List;

/**
 * @param score null when the model was not used (fallback)
 *
 * @author Animesh Kumar Dubey
 */
public record ScoreResponse(
        String transactionId,
        Decision decision,
        Double score,
        List<String> reasons,
        String modelVersion,
        double latencyMs,
        boolean fallbackUsed) {
}
