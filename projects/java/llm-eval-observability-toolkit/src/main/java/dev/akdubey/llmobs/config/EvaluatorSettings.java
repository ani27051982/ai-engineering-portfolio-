package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.sdk.Redactor;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

/**
 * {@code config/evaluators.yaml}: per-route sampling rates and evaluator lists, the rules each evaluator applies
 * (forbidden patterns, output schema, latency SLO, groundedness minimum, judge rubric), the PII patterns, the
 * refusal phrases and the stopword list. Shared with the Python implementation, which reads the same file.
 *
 * @author Animesh Kumar Dubey
 */
public record EvaluatorSettings(double defaultSampleRate, List<String> defaultEvaluators, Map<String, Route> routes,
                                List<String> refusalPhrases, Set<String> stopwords, int judgePassScore,
                                Redactor pii) {

    /** The evaluators a route can list; reference_match needs a dataset item and runs offline only. */
    static final Set<String> EVALUATORS = Set.of("json_schema", "forbidden_content", "pii_leak", "refusal",
            "groundedness", "latency_slo", "llm_judge");
    /** The setting an evaluator cannot work without. */
    private static final Map<String, String> NEEDS = Map.of("json_schema", "output_schema", "forbidden_content",
            "forbidden_patterns", "groundedness", "groundedness_min", "latency_slo", "latency_slo_ms", "llm_judge",
            "judge_rubric");
    private static final String FILE = "config/evaluators.yaml";

    /** A named regular expression whose match fails the forbidden_content evaluator. */
    public record NamedPattern(String name, Pattern pattern) {
    }

    /** The settings of one route. Fields an evaluator does not need may be null. */
    public record Route(String name, double sampleRate, Long latencySloMs, List<String> evaluators,
                        List<NamedPattern> forbiddenPatterns, JsonNode outputSchema, Double groundednessMin,
                        String judgeRubric) {
    }

    public static EvaluatorSettings load() {
        return fromYaml(SharedFiles.yaml(FILE));
    }

    public static EvaluatorSettings fromYaml(JsonNode root) {
        RuleFile file = new RuleFile(FILE, root).allow(Set.of("version", "default_sample_rate", "default_evaluators",
                "routes", "pii_patterns", "refusal_phrases", "stopwords", "judge_pass_score"));
        Map<String, Route> routes = new LinkedHashMap<>();
        for (RuleFile r : file.members("routes")) {
            String name = r.path().substring((FILE + ".routes.").length());
            r.allow(Set.of("sample_rate", "latency_slo_ms", "evaluators", "forbidden_patterns", "output_schema",
                    "groundedness_min", "judge_rubric"));
            List<NamedPattern> patterns = new ArrayList<>();
            if (r.has("forbidden_patterns")) {
                for (RuleFile p : r.list("forbidden_patterns")) {
                    patterns.add(new NamedPattern(p.allow(Set.of("name", "regex")).text("name"), regex(p, "regex")));
                }
            }
            List<String> evaluators = r.texts("evaluators");
            for (String evaluator : evaluators) {
                if (!EVALUATORS.contains(evaluator)) {
                    throw r.error("evaluators", "names an unknown evaluator: " + evaluator);
                }
                if (NEEDS.containsKey(evaluator) && !r.has(NEEDS.get(evaluator))) {
                    throw r.error(NEEDS.get(evaluator), "is missing; the evaluator " + evaluator + " needs it");
                }
            }
            routes.put(name, new Route(name, r.number("sample_rate", 0, 1),
                    r.has("latency_slo_ms") ? (long) r.whole("latency_slo_ms", 1) : null, evaluators,
                    List.copyOf(patterns), r.has("output_schema") ? r.raw("output_schema") : null,
                    r.has("groundedness_min") ? r.number("groundedness_min", 0, 1) : null,
                    r.optionalText("judge_rubric")));
        }
        List<String> defaults = file.has("default_evaluators") ? file.texts("default_evaluators") : List.of();
        if (!Set.of("pii_leak", "refusal").containsAll(defaults)) {
            throw file.error("default_evaluators", "can only hold pii_leak and refusal, not " + defaults);
        }
        RuleFile pii = file.object("pii_patterns").allow(Set.of("card", "email", "phone"));
        Redactor redactor = new Redactor(regex(pii, "card"), regex(pii, "email"), regex(pii, "phone"));
        int passScore = file.whole("judge_pass_score", 1);
        if (passScore > 5) {
            throw file.error("judge_pass_score", "must be 1 to 5");
        }
        double defaultRate = file.has("default_sample_rate") ? file.number("default_sample_rate", 0, 1) : 0;
        return new EvaluatorSettings(defaultRate, defaults, Map.copyOf(routes),
                file.texts("refusal_phrases").stream().map(p -> p.toLowerCase(Locale.ROOT)).toList(),
                file.texts("stopwords").stream().map(w -> w.toLowerCase(Locale.ROOT))
                        .collect(Collectors.toUnmodifiableSet()), passScore,
                redactor);
    }

    private static Pattern regex(RuleFile r, String field) {
        try {
            return Pattern.compile(r.text(field));
        } catch (PatternSyntaxException e) {
            throw r.error(field, "is not a regular expression: " + e.getDescription());
        }
    }

    /** The route's settings, or a default route that only runs the default evaluators. */
    public Route route(String name) {
        Route r = routes.get(name);
        if (r != null) {
            return r;
        }
        return new Route(name, defaultSampleRate, null, defaultEvaluators, List.of(), null, null, null);
    }
}
