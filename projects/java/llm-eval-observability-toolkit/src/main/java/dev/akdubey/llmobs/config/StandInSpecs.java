package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads {@code data/variants.yaml} into the SDK's {@link StandInSpec}.
 *
 * @author Animesh Kumar Dubey
 */
public final class StandInSpecs {

    private StandInSpecs() {
    }

    public static StandInSpec load() {
        return fromYaml(SharedFiles.yaml("data/variants.yaml"));
    }

    public static StandInSpec fromYaml(JsonNode root) {
        Map<String, String> templates = new LinkedHashMap<>();
        root.path("prompt_templates").fields().forEachRemaining(e -> templates.put(e.getKey(), e.getValue().asText()));
        Map<String, StandInSpec.Variant> variants = new LinkedHashMap<>();
        root.path("variants").fields().forEachRemaining(e -> {
            JsonNode v = e.getValue();
            List<StandInSpec.Weakness> weaknesses = new ArrayList<>();
            v.path("weaknesses").forEach(w -> weaknesses.add(weakness(w)));
            JsonNode lat = v.path("latency");
            variants.put(e.getKey(), new StandInSpec.Variant(e.getKey(), v.path("model").asText(),
                    v.path("description").asText(""), lat.path("base_ms").asDouble(),
                    lat.path("per_output_token_ms").asDouble(), lat.path("jitter_ms").asDouble(),
                    List.copyOf(weaknesses)));
        });
        return new StandInSpec(root.path("system").asText("standin"), Map.copyOf(templates),
                root.path("claim").asText(), root.path("phone_sentence").asText(), variants);
    }

    public static StandInSpec.Weakness weakness(JsonNode w) {
        List<String> routes = null;
        if (w.has("routes")) {
            routes = new ArrayList<>();
            for (JsonNode r : w.get("routes")) {
                routes.add(r.asText());
            }
        }
        return new StandInSpec.Weakness(w.path("type").asText(), w.path("rate").asDouble(1.0), routes,
                w.path("factor").asInt(1));
    }
}
