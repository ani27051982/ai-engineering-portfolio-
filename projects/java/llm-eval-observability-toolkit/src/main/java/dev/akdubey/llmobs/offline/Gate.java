package dev.akdubey.llmobs.offline;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.config.GateThresholds;
import dev.akdubey.llmobs.store.Num;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * The offline regression gate ({@code evals gate}): compares a candidate report with a baseline report of the same
 * dataset and fails when the candidate's item pass rate, any evaluator's pass rate, total cost or p95 latency got
 * worse by more than the thresholds in {@code config/gate.yaml}. Changes are candidate minus baseline for pass
 * rates and candidate / baseline - 1 for cost and latency. latency_slo is judged through the p95 check only.
 *
 * @author Animesh Kumar Dubey
 */
public final class Gate {

    private final GateThresholds thresholds;

    public Gate(GateThresholds thresholds) {
        this.thresholds = thresholds;
    }

    /** Thrown when the two reports cannot be compared (CLI exit code 2). */
    public static final class BadInputException extends RuntimeException {
        public BadInputException(String message) {
            super(message);
        }
    }

    public Map<String, Object> compare(JsonNode baseline, JsonNode candidate) {
        for (JsonNode r : List.of(baseline, candidate)) {
            if (!r.path("summary").isObject() || !r.path("summary").path("pass_rate").isNumber()) {
                throw new BadInputException("not an offline run report: " + r.path("run_id").asText("(no run_id)"));
            }
        }
        if (!baseline.path("dataset").asText().equals(candidate.path("dataset").asText())) {
            throw new BadInputException("reports are for different datasets: " + baseline.path("dataset").asText()
                    + " and " + candidate.path("dataset").asText());
        }
        JsonNode b = baseline.path("summary");
        JsonNode c = candidate.path("summary");
        List<Map<String, Object>> checks = new ArrayList<>();
        checks.add(drop("pass_rate", b.path("pass_rate").asDouble(), c.path("pass_rate").asDouble(),
                thresholds.maxPassRateDrop()));
        TreeSet<String> names = new TreeSet<>();
        Iterator<String> it = b.path("evaluators").fieldNames();
        it.forEachRemaining(names::add);
        for (String name : names) {
            if ("latency_slo".equals(name)) {
                continue;
            }
            JsonNode cand = c.path("evaluators").path(name);
            double cb = b.path("evaluators").path(name).path("pass_rate").asDouble();
            if (!cand.path("pass_rate").isNumber()) {
                Map<String, Object> missing = check("evaluator:" + name, cb, null, null, thresholds.maxEvaluatorDrop(),
                        false);
                checks.add(missing);
                continue;
            }
            checks.add(drop("evaluator:" + name, cb, cand.path("pass_rate").asDouble(), thresholds.maxEvaluatorDrop()));
        }
        checks.add(increase("cost_usd", b.path("cost_usd").asDouble(), c.path("cost_usd").asDouble(),
                thresholds.maxCostIncrease()));
        checks.add(increase("latency_p95_ms", b.path("latency_ms").path("p95").asDouble(),
                c.path("latency_ms").path("p95").asDouble(), thresholds.maxP95LatencyIncrease()));
        List<String> failures = checks.stream().filter(x -> !(Boolean) x.get("passed"))
                .map(x -> (String) x.get("name")).toList();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("passed", failures.isEmpty());
        out.put("baseline", baseline.path("run_id").asText());
        out.put("candidate", candidate.path("run_id").asText());
        out.put("checks", checks);
        out.put("failures", failures);
        return out;
    }

    // Gate arithmetic of docs/contract.md: every change is rounded half-up to 4 decimals before it is compared.
    private static Map<String, Object> drop(String name, double baseline, double candidate, double limit) {
        double change = Num.round(candidate - baseline, 4);
        return check(name, baseline, candidate, change, limit, -change <= limit);
    }

    private static Map<String, Object> increase(String name, double baseline, double candidate, double limit) {
        double change = baseline == 0 ? 0.0 : Num.round(candidate / baseline - 1, 4);
        return check(name, baseline, candidate, change, limit, change <= limit);
    }

    private static Map<String, Object> check(String name, double baseline, Double candidate, Double change,
                                             double limit, boolean passed) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("name", name);
        m.put("baseline", baseline);
        m.put("candidate", candidate);
        m.put("change", change);
        m.put("limit", limit);
        m.put("passed", passed);
        return m;
    }
}
