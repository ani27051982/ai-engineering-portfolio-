package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * {@code config/evaluators.yaml}: per-route sampling rates and evaluator lists, the rules each evaluator applies
 * (forbidden patterns, output schema, latency SLO, groundedness minimum, judge rubric), the PII patterns, the
 * refusal phrases and the stopword list. Shared with the Python implementation, which reads the same file.
 *
 * @author Animesh Kumar Dubey
 */
public record EvaluatorSettings(double defaultSampleRate, List<String> defaultEvaluators, Map<String, Route> routes,
                                List<String> refusalPhrases, Set<String> stopwords, int judgePassScore) {

    /** A named regular expression whose match fails the forbidden_content evaluator. */
    public record NamedPattern(String name, Pattern pattern) {
    }

    /** The settings of one route. Fields an evaluator does not need may be null. */
    public record Route(String name, double sampleRate, Long latencySloMs, List<String> evaluators,
                        List<NamedPattern> forbiddenPatterns, JsonNode outputSchema, Double groundednessMin,
                        String judgeRubric) {
    }

    public static EvaluatorSettings load() {
        return fromYaml(SharedFiles.yaml("config/evaluators.yaml"));
    }

    public static EvaluatorSettings fromYaml(JsonNode root) {
        Map<String, Route> routes = new LinkedHashMap<>();
        root.path("routes").fields().forEachRemaining(e -> {
            JsonNode r = e.getValue();
            List<NamedPattern> patterns = new ArrayList<>();
            r.path("forbidden_patterns").forEach(p ->
                    patterns.add(new NamedPattern(p.path("name").asText(), Pattern.compile(p.path("regex").asText()))));
            routes.put(e.getKey(), new Route(e.getKey(), r.path("sample_rate").asDouble(0.0),
                    r.hasNonNull("latency_slo_ms") ? r.path("latency_slo_ms").asLong() : null,
                    strings(r.path("evaluators")), List.copyOf(patterns),
                    r.hasNonNull("output_schema") ? r.get("output_schema") : null,
                    r.hasNonNull("groundedness_min") ? r.path("groundedness_min").asDouble() : null,
                    r.hasNonNull("judge_rubric") ? r.path("judge_rubric").asText() : null));
        });
        return new EvaluatorSettings(root.path("default_sample_rate").asDouble(0.0),
                strings(root.path("default_evaluators")), Map.copyOf(routes), strings(root.path("refusal_phrases")),
                Set.copyOf(new LinkedHashSet<>(strings(root.path("stopwords")))), root.path("judge_pass_score").asInt(4));
    }

    /** The route's settings, or a default route that only runs the default evaluators. */
    public Route route(String name) {
        Route r = routes.get(name);
        if (r != null) {
            return r;
        }
        return new Route(name, defaultSampleRate, null, defaultEvaluators, List.of(), null, null, null);
    }

    private static List<String> strings(JsonNode array) {
        List<String> out = new ArrayList<>();
        array.forEach(n -> out.add(n.asText()));
        return List.copyOf(out);
    }
}
