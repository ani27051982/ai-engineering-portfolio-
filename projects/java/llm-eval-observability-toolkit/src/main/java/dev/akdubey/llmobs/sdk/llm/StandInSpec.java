package dev.akdubey.llmobs.sdk.llm;

import java.util.List;
import java.util.Map;

/**
 * The stand-in variants, prompt templates and texts of {@code data/variants.yaml}, as plain records so the SDK
 * needs no YAML parser (the application loads the file).
 *
 * @author Animesh Kumar Dubey
 */
public record StandInSpec(String system, Map<String, String> promptTemplates, String claim, String phoneSentence,
                          Map<String, Variant> variants) {

    /** One variant: the model id it reports, its latency model and its weaknesses in order. */
    public record Variant(String name, String model, String description, double baseMs, double perOutputTokenMs,
                          double jitterMs, List<Weakness> weaknesses) {
    }

    /**
     * A deliberate weakness. {@code routes} null means every route; {@code factor} is used by {@code verbose}.
     */
    public record Weakness(String type, double rate, List<String> routes, int factor) {

        public boolean appliesTo(String route) {
            return routes == null || routes.contains(route);
        }
    }

    public Variant variant(String name) {
        Variant v = variants.get(name);
        if (v == null) {
            throw new IllegalArgumentException("unknown variant '" + name + "', known: " + variants.keySet());
        }
        return v;
    }

    /** Fills a route's template: {input}, {tool_name}, {tool_result} and {documents}. */
    public String prompt(String route, String input, String toolName, String toolResult, List<String> documents) {
        String template = promptTemplates.get(route);
        if (template == null) {
            throw new IllegalArgumentException("no prompt template for route " + route);
        }
        String docs = documents == null || documents.isEmpty() ? "(none)"
                : String.join("\n", documents.stream().map(d -> "- " + d).toList());
        return template.replace("{input}", input)
                .replace("{tool_name}", toolName == null ? "" : toolName)
                .replace("{tool_result}", toolResult == null ? "" : toolResult)
                .replace("{documents}", docs);
    }
}
