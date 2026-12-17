package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * The offline regression gate thresholds of {@code config/gate.yaml}.
 *
 * @author Animesh Kumar Dubey
 */
public record GateThresholds(double maxPassRateDrop, double maxEvaluatorDrop, double maxCostIncrease,
                             double maxP95LatencyIncrease) {

    public static GateThresholds load() {
        JsonNode n = SharedFiles.yaml("config/gate.yaml");
        return new GateThresholds(n.path("max_pass_rate_drop").asDouble(), n.path("max_evaluator_drop").asDouble(),
                n.path("max_cost_increase").asDouble(), n.path("max_p95_latency_increase").asDouble());
    }
}
