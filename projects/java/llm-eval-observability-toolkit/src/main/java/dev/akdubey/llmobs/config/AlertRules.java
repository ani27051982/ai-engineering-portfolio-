package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The alert rules of {@code config/alert_rules.yaml} and the evaluation interval. Each rule has a type that
 * decides its condition (see the file's header), optional selectors that narrow the spans it looks at, a
 * {@code for} duration the condition must hold before the alert fires, and a severity.
 *
 * @author Animesh Kumar Dubey
 */
public record AlertRules(Duration evaluationInterval, List<Rule> rules) {

    public static final Set<String> TYPES =
            Set.of("latency_p95", "error_rate", "daily_cost", "eval_pass_rate_drop", "pii_leak_count");

    /**
     * One rule. Fields a type does not use are null. {@link #threshold()} is the number the condition compares
     * with: threshold_ms, threshold, budget_usd or max_drop.
     */
    public record Rule(String name, String type, String app, String route, String model, Duration window,
                       Duration baselineWindow, double threshold, int minRequests, int minSamples,
                       String evaluator, Duration forDuration, String severity, String summary) {

        /** Selector labels, published with the alert. */
        public Map<String, String> labels() {
            Map<String, String> l = new LinkedHashMap<>();
            if (app != null) {
                l.put("app", app);
            }
            if (route != null) {
                l.put("route", route);
            }
            if (model != null) {
                l.put("model", model);
            }
            if (evaluator != null) {
                l.put("evaluator", evaluator);
            }
            return l;
        }
    }

    public static AlertRules load() {
        return fromYaml(SharedFiles.yaml("config/alert_rules.yaml"));
    }

    public static AlertRules fromYaml(JsonNode root) {
        List<Rule> rules = new ArrayList<>();
        for (JsonNode r : root.path("rules")) {
            String type = r.path("type").asText();
            if (!TYPES.contains(type)) {
                throw new IllegalArgumentException("alert rule " + r.path("name").asText() + ": unknown type " + type);
            }
            double threshold = switch (type) {
                case "latency_p95" -> r.path("threshold_ms").asDouble();
                case "daily_cost" -> r.path("budget_usd").asDouble();
                case "eval_pass_rate_drop" -> r.path("max_drop").asDouble();
                default -> r.path("threshold").asDouble();
            };
            rules.add(new Rule(r.path("name").asText(), type, text(r, "app"), text(r, "route"), text(r, "model"),
                    r.has("window") ? Durations.parse(r.path("window").asText()) : Duration.ofDays(1),
                    r.has("baseline_window") ? Durations.parse(r.path("baseline_window").asText()) : null,
                    threshold, r.path("min_requests").asInt(1), r.path("min_samples").asInt(1), text(r, "evaluator"),
                    Durations.parse(r.path("for").asText("0m")), r.path("severity").asText("warning"),
                    r.path("summary").asText("")));
        }
        return new AlertRules(Duration.ofSeconds(root.path("evaluation_interval_s").asLong(60)), List.copyOf(rules));
    }

    private static String text(JsonNode n, String field) {
        return n.hasNonNull(field) ? n.get(field).asText() : null;
    }
}
