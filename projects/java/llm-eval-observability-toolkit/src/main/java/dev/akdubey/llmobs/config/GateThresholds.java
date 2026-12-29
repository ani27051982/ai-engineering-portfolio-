package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Set;

/**
 * The offline regression gate thresholds of {@code config/gate.yaml}.
 *
 * @author Animesh Kumar Dubey
 */
public record GateThresholds(double maxPassRateDrop, double maxEvaluatorDrop, double maxCostIncrease,
                             double maxP95LatencyIncrease) {

    public static GateThresholds load() {
        return fromYaml(SharedFiles.yaml("config/gate.yaml"));
    }

    public static GateThresholds fromYaml(JsonNode root) {
        RuleFile f = new RuleFile("config/gate.yaml", root).allow(Set.of("version", "max_pass_rate_drop",
                "max_evaluator_drop", "max_cost_increase", "max_p95_latency_increase"));
        return new GateThresholds(f.number("max_pass_rate_drop", 0, 1), f.number("max_evaluator_drop", 0, 1),
                f.number("max_cost_increase", 0, Double.MAX_VALUE),
                f.number("max_p95_latency_increase", 0, Double.MAX_VALUE));
    }
}
