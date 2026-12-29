package dev.akdubey.llmobs.offline;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.config.GateThresholds;
import dev.akdubey.llmobs.store.Num;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * The offline regression gate ({@code evals gate}): compares a candidate report with a baseline report of the same
 * dataset and the same items, and fails when the candidate's item pass rate, any evaluator's pass rate, total cost or p95
 * latency got worse by more than the thresholds in {@code config/gate.yaml}. Changes are candidate minus baseline for pass
 * rates and candidate / baseline - 1 for cost and latency. latency_slo is judged through the p95 check only.
 *
 * @author Animesh Kumar Dubey
 */
public final class Gate {

    private final GateThresholds thresholds;

    public Gate(GateThresholds thresholds) {
        this.thresholds = thresholds;
    }

    /** Thrown when the two reports cannot be compared (CLI exit code 2, HTTP 422). */
    public static final class BadInputException extends RuntimeException {
        public BadInputException(String message) {
            super(message);
        }
    }

    public Map<String, Object> compare(JsonNode baseline, JsonNode candidate) {
        requireFields(baseline);
        requireFields(candidate);
        if (!baseline.path("dataset").asText().equals(candidate.path("dataset").asText())) {
            throw new BadInputException("reports are for different datasets: " + baseline.path("dataset").asText()
                    + " and " + candidate.path("dataset").asText());
        }
        requireSameItems(baseline, candidate);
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
        if (b.path("cost_usd").isNumber() && c.path("cost_usd").isNumber()) {
            checks.add(increase("cost_usd", b.path("cost_usd").asDouble(), c.path("cost_usd").asDouble(),
                    thresholds.maxCostIncrease()));
        } else {
            // A model without a price: whether it became more expensive is unknown, and unknown does not pass.
            checks.add(check("cost_usd", number(b.path("cost_usd")), number(c.path("cost_usd")), null,
                    thresholds.maxCostIncrease(), false));
        }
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

    private static void requireFields(JsonNode report) {
        if (report == null || !report.isObject()) {
            throw new BadInputException("not an offline run report");
        }
        JsonNode s = report.path("summary");
        List<String> missing = new ArrayList<>();
        for (String field : List.of("items", "pass_rate")) {
            if (!s.path(field).isNumber()) {
                missing.add("summary." + field);
            }
        }
        if (!s.path("latency_ms").path("p95").isNumber()) {
            missing.add("summary.latency_ms.p95");
        }
        if (!s.has("cost_usd") || !s.get("cost_usd").isNumber() && !s.get("cost_usd").isNull()) {
            missing.add("summary.cost_usd");
        }
        if (!s.path("evaluators").isObject()) {
            missing.add("summary.evaluators");
        }
        s.path("evaluators").fields().forEachRemaining(e -> {
            if (!e.getValue().path("pass_rate").isNumber()) {
                missing.add("summary.evaluators." + e.getKey() + ".pass_rate");
            }
        });
        if (!missing.isEmpty()) {
            throw new BadInputException("not a complete offline run report: " + report.path("run_id").asText("(no run_id)")
                    + " lacks " + String.join(", ", missing));
        }
    }

    /** A run that lost its failing items would look better than it is. */
    private static void requireSameItems(JsonNode baseline, JsonNode candidate) {
        List<String> b = itemIds(baseline);
        List<String> c = itemIds(candidate);
        int bn = baseline.path("summary").path("items").asInt();
        int cn = candidate.path("summary").path("items").asInt();
        boolean same = b == null || c == null ? bn == cn : b.equals(c);
        if (!same) {
            throw new BadInputException("reports are for different items of " + baseline.path("dataset").asText() + ": "
                    + (b == null ? bn : b.size()) + " in the baseline, " + (c == null ? cn : c.size())
                    + " in the candidate");
        }
    }

    /** The sorted item ids, or null for a report without them. */
    private static List<String> itemIds(JsonNode report) {
        List<String> ids = new ArrayList<>();
        for (JsonNode item : report.path("items")) {
            if (!item.hasNonNull("id")) {
                return null;
            }
            ids.add(item.get("id").asText());
        }
        Collections.sort(ids);
        return ids.isEmpty() ? null : ids;
    }

    private static Double number(JsonNode n) {
        return n.isNumber() ? n.asDouble() : null;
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

    private static Map<String, Object> check(String name, Double baseline, Double candidate, Double change,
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
