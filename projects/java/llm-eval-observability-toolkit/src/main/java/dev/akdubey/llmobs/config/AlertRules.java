package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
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

    private static final String FILE = "config/alert_rules.yaml";
    private static final Set<String> SEVERITIES = Set.of("info", "warning", "critical");
    private static final Set<String> COMMON =
            Set.of("name", "type", "app", "route", "model", "for", "severity", "summary");
    private static final Map<String, Set<String>> FIELDS = Map.of(
            "latency_p95", Set.of("window", "threshold_ms", "min_requests"),
            "error_rate", Set.of("window", "threshold", "min_requests"),
            "daily_cost", Set.of("budget_usd"),
            "eval_pass_rate_drop", Set.of("window", "baseline_window", "evaluator", "max_drop", "min_samples"),
            "pii_leak_count", Set.of("window", "threshold"));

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
        return fromYaml(SharedFiles.yaml(FILE));
    }

    public static AlertRules fromYaml(JsonNode root) {
        RuleFile file = new RuleFile(FILE, root).allow(Set.of("version", "evaluation_interval_s", "rules"));
        List<Rule> rules = new ArrayList<>();
        Set<String> names = new HashSet<>();
        for (RuleFile r : file.list("rules")) {
            String type = r.text("type");
            if (!TYPES.contains(type)) {
                throw r.error("type", "is unknown: " + type);
            }
            Set<String> allowed = new HashSet<>(COMMON);
            allowed.addAll(FIELDS.get(type));
            r.allow(allowed);
            String name = r.text("name");
            if (!names.add(name)) {
                throw r.error("name", "is used twice");
            }
            double threshold = switch (type) {
                case "latency_p95" -> r.number("threshold_ms", 0, Double.MAX_VALUE);
                case "daily_cost" -> r.number("budget_usd", 0, Double.MAX_VALUE);
                case "eval_pass_rate_drop" -> r.number("max_drop", 0, 1);
                case "error_rate" -> r.number("threshold", 0, 1);
                default -> r.number("threshold", 0, Double.MAX_VALUE);
            };
            boolean passRate = "eval_pass_rate_drop".equals(type);
            String severity = r.has("severity") ? r.text("severity") : "warning";
            if (!SEVERITIES.contains(severity)) {
                throw r.error("severity", "must be info, warning or critical, not " + severity);
            }
            String evaluator = passRate ? r.text("evaluator") : null;
            if (passRate && !EvaluatorSettings.EVALUATORS.contains(evaluator)) {
                throw r.error("evaluator", "is unknown: " + evaluator);
            }
            rules.add(new Rule(name, type, r.optionalText("app"), r.optionalText("route"), r.optionalText("model"),
                    "daily_cost".equals(type) ? Duration.ofDays(1) : r.window("window"),
                    passRate ? r.window("baseline_window") : null, threshold,
                    r.has("min_requests") ? r.whole("min_requests", 1) : 1,
                    r.has("min_samples") ? r.whole("min_samples", 1) : 1, evaluator,
                    r.has("for") ? r.duration("for") : Duration.ZERO, severity,
                    r.has("summary") ? r.text("summary") : name));
        }
        int interval = file.has("evaluation_interval_s") ? file.whole("evaluation_interval_s", 1) : 60;
        return new AlertRules(Duration.ofSeconds(interval), List.copyOf(rules));
    }
}
