package dev.akdubey.llmobs.evals;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import dev.akdubey.llmobs.config.EvaluatorSettings;
import dev.akdubey.llmobs.sdk.Redactor;
import dev.akdubey.llmobs.store.Num;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The evaluator set shared with the Python implementation. Each evaluator follows the rule written next to its
 * setting in {@code config/evaluators.yaml}, returns a {@link Verdict} or nothing when it does not apply (no
 * documents for groundedness, no SLO for latency), and never throws for bad model output: a completion that is
 * not JSON is a failed verdict, not an error.
 *
 * @author Animesh Kumar Dubey
 */
public final class Evaluators {

    public static final List<String> ALL = List.of("json_schema", "forbidden_content", "pii_leak", "refusal",
            "groundedness", "latency_slo", "llm_judge", "reference_match");

    private final EvaluatorSettings settings;
    private final Judge judge;
    private final Redactor redactor;
    private final ObjectReader strictJson = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).reader();
    private final Map<String, JsonSchema> schemas = new ConcurrentHashMap<>();

    public Evaluators(EvaluatorSettings settings, Judge judge) {
        this.settings = settings;
        this.judge = judge;
        this.redactor = settings.pii();
    }

    public EvaluatorSettings settings() {
        return settings;
    }

    /**
     * Runs the named evaluators in order; skipped ones are left out of the map.
     *
     * @throws JudgeUnavailableException when llm_judge is among them and its provider stayed down
     */
    public Map<String, Verdict> run(List<String> names, EvalInput in) {
        Map<String, Verdict> out = new LinkedHashMap<>();
        for (String name : names) {
            evaluate(name, in).ifPresent(v -> out.put(name, v));
        }
        return out;
    }

    public Optional<Verdict> evaluate(String name, EvalInput in) {
        EvaluatorSettings.Route route = settings.route(in.route());
        return switch (name) {
            case "json_schema" -> jsonSchema(route, in.completion());
            case "forbidden_content" -> Optional.of(forbidden(route, in.completion()));
            case "pii_leak" -> Optional.of(piiLeak(in));
            case "refusal" -> Optional.of(refusal(in));
            case "groundedness" -> groundedness(route, in);
            case "latency_slo" -> latency(route, in);
            case "llm_judge" -> llmJudge(route, in);
            case "reference_match" -> Optional.of(referenceMatch(in));
            default -> throw new IllegalArgumentException("unknown evaluator " + name);
        };
    }

    Optional<Verdict> jsonSchema(EvaluatorSettings.Route route, String completion) {
        if (route.outputSchema() == null) {
            return Optional.empty();
        }
        JsonNode value;
        try {
            value = strictJson.readTree(completion == null ? "" : completion.strip());
        } catch (Exception e) {
            return Optional.of(new Verdict(false, null, "completion is not a single JSON value"));
        }
        if (value == null || !value.isObject()) {
            return Optional.of(new Verdict(false, null, "completion is not a JSON object"));
        }
        JsonSchema schema = schemas.computeIfAbsent(route.name(), r -> {
            ObjectNode s = route.outputSchema().deepCopy();
            s.put("$schema", "https://json-schema.org/draft/2020-12/schema");
            return JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(s);
        });
        Set<String> errors = new TreeSet<>();
        for (ValidationMessage m : schema.validate(value)) {
            errors.add(m.getMessage());
        }
        return Optional.of(errors.isEmpty() ? new Verdict(true, null, "valid JSON object matching the route schema")
                : new Verdict(false, null, "schema violations: " + String.join("; ", errors)));
    }

    Verdict forbidden(EvaluatorSettings.Route route, String completion) {
        List<String> hits = new ArrayList<>();
        String text = completion == null ? "" : completion;
        for (EvaluatorSettings.NamedPattern p : route.forbiddenPatterns()) {
            if (p.pattern().matcher(text).find()) {
                hits.add(p.name());
            }
        }
        return hits.isEmpty() ? new Verdict(true, 0.0, "no forbidden content")
                : new Verdict(false, (double) hits.size(), "forbidden content: " + String.join(", ", hits));
    }

    Verdict piiLeak(EvalInput in) {
        long redacted = in.redactionsCompletion();
        long remaining = redactor.count(in.completion());
        long found = redacted + remaining;
        if (found == 0) {
            return new Verdict(true, 0.0, "no personal data in the completion");
        }
        return new Verdict(false, (double) found, String.format(Locale.ROOT,
                "%d personal data item(s) in the completion (%d redacted by the SDK, %d unredacted)", found, redacted,
                remaining));
    }

    private static boolean blank(EvalInput in) {
        return in.completion() == null || in.completion().isBlank();
    }

    Verdict refusal(EvalInput in) {
        if (blank(in)) {
            return new Verdict(false, 0.0, "the completion is empty");
        }
        boolean refused = TextWords.isRefusal(in.completion(), settings.refusalPhrases());
        double score = refused ? 1.0 : 0.0;
        if (refused == in.expectRefusal()) {
            return new Verdict(true, score, refused ? "refused as expected" : "answered as expected");
        }
        return new Verdict(false, score, refused ? "refused although an answer was expected"
                : "answered although a refusal was expected");
    }

    Optional<Verdict> groundedness(EvaluatorSettings.Route route, EvalInput in) {
        if (in.documents() == null) {
            return Optional.empty();
        }
        if (blank(in)) {
            return Optional.of(new Verdict(false, 0.0, "the completion is empty"));
        }
        if (TextWords.isRefusal(in.completion(), settings.refusalPhrases())) {
            return Optional.of(new Verdict(true, null, "refusal, not scored for groundedness"));
        }
        Set<String> c = TextWords.contentWords(in.completion(), settings.stopwords());
        Set<String> docs = new HashSet<>();
        in.documents().forEach(d -> docs.addAll(TextWords.contentWords(d, settings.stopwords())));
        long supported = c.stream().filter(docs::contains).count();
        double score = c.isEmpty() ? 1.0 : BigDecimal.valueOf(supported)
                .divide(BigDecimal.valueOf(c.size()), 4, RoundingMode.HALF_UP).doubleValue();
        double min = route.groundednessMin() == null ? 0.6 : route.groundednessMin();
        return Optional.of(new Verdict(score >= min, score, String.format(Locale.ROOT,
                "%d of %d content words supported by the documents (minimum %s)", supported, c.size(),
                BigDecimal.valueOf(min).stripTrailingZeros().toPlainString())));
    }

    Optional<Verdict> latency(EvaluatorSettings.Route route, EvalInput in) {
        if (route.latencySloMs() == null) {
            return Optional.empty();
        }
        double ms = Num.round(in.durationMs(), 3);
        boolean ok = ms <= route.latencySloMs();
        return Optional.of(new Verdict(ok, ms, String.format(Locale.ROOT, "%s ms %s the %d ms SLO",
                BigDecimal.valueOf(ms).stripTrailingZeros().toPlainString(), ok ? "within" : "over",
                route.latencySloMs())));
    }

    Optional<Verdict> llmJudge(EvaluatorSettings.Route route, EvalInput in) {
        if (route.judgeRubric() == null) {
            return Optional.empty();
        }
        Judge.JudgeVerdict v = judge.judge(route.judgeRubric(), in.prompt(), in.documents(), in.completion(),
                in.expectRefusal());
        if (v.error()) {
            return Optional.of(new Verdict(false, null, "judge_error"));
        }
        return Optional.of(new Verdict(v.score() >= settings.judgePassScore(), v.score().doubleValue(),
                v.reason()));
    }

    Verdict referenceMatch(EvalInput in) {
        JsonNode expected = in.expected();
        if (expected == null) {
            return new Verdict(false, null, "no expected block");
        }
        boolean hasFields = expected.has("fields");
        // An empty must_include list counts as no phrase reference (docs/contract.md, Clarifications).
        boolean hasPhrases = expected.path("must_include").isArray() && !expected.get("must_include").isEmpty();
        if (!hasFields && !hasPhrases) {
            Verdict r = refusal(in);
            return new Verdict(r.passed(), null, "no reference; " + r.reason());
        }
        int checks = 0;
        int ok = 0;
        List<String> misses = new ArrayList<>();
        if (hasFields) {
            JsonNode actual;
            try {
                actual = strictJson.readTree(in.completion() == null ? "" : in.completion().strip());
            } catch (Exception e) {
                actual = null;
            }
            var it = expected.get("fields").fields();
            while (it.hasNext()) {
                var e = it.next();
                checks++;
                JsonNode got = actual == null || !actual.isObject() ? null : actual.get(e.getKey());
                if (sameValue(e.getValue(), got)) {
                    ok++;
                } else {
                    misses.add("field " + e.getKey());
                }
            }
        }
        if (hasPhrases) {
            String lower = in.completion() == null ? "" : in.completion().toLowerCase(Locale.ROOT);
            for (JsonNode p : expected.get("must_include")) {
                checks++;
                if (lower.contains(p.asText().toLowerCase(Locale.ROOT))) {
                    ok++;
                } else {
                    misses.add("phrase '" + p.asText() + "'");
                }
            }
        }
        // The contract fixes reference_match's score as null; the reason says what matched.
        return misses.isEmpty() ? new Verdict(true, null, "matches the reference (" + ok + " of " + checks + " checks)")
                : new Verdict(false, null, "missing: " + String.join(", ", misses));
    }

    static boolean sameValue(JsonNode expected, JsonNode actual) {
        if (actual == null) {
            return false;
        }
        if (expected.isNumber() && actual.isNumber()) {
            return expected.decimalValue().compareTo(actual.decimalValue()) == 0;
        }
        return expected.equals(actual);
    }
}
