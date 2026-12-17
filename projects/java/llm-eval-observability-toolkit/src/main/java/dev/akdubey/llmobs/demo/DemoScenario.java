package dev.akdubey.llmobs.demo;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.config.SharedFiles;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code data/scenarios/demo_day.yaml}: one simulated day of traffic from three fictional apps with incidents.
 *
 * @author Animesh Kumar Dubey
 */
public record DemoScenario(String name, LocalDate day, int requests, int users, List<Traffic> traffic,
                           List<Incident> incidents) {

    /** One app's share of the traffic and its variant mix (both in file order). */
    public record Traffic(String app, String route, double weight, Map<String, Double> variants) {
    }

    /** An incident window [from, to) of one app. Unused fields are null. */
    public record Incident(String type, String app, LocalTime from, LocalTime to, Double rate, Double errorLatencyMs,
                           Double multiplier, Integer factor, JsonNode weakness) {

        public boolean appliesAt(String requestApp, LocalTime t) {
            return app.equals(requestApp) && !t.isBefore(from) && t.isBefore(to);
        }
    }

    public Instant dayStart() {
        return day.atStartOfDay().toInstant(ZoneOffset.UTC);
    }

    public static DemoScenario load() {
        return fromYaml(SharedFiles.yaml("data/scenarios/demo_day.yaml"));
    }

    public static DemoScenario fromYaml(JsonNode root) {
        List<Traffic> traffic = new ArrayList<>();
        for (JsonNode t : root.path("traffic")) {
            Map<String, Double> variants = new LinkedHashMap<>();
            t.path("variants").fields().forEachRemaining(e -> variants.put(e.getKey(), e.getValue().asDouble()));
            traffic.add(new Traffic(t.path("app").asText(), t.path("route").asText(), t.path("weight").asDouble(),
                    variants));
        }
        List<Incident> incidents = new ArrayList<>();
        for (JsonNode i : root.path("incidents")) {
            incidents.add(new Incident(i.path("type").asText(), i.path("app").asText(),
                    LocalTime.parse(i.path("from").asText()), LocalTime.parse(i.path("to").asText()),
                    i.hasNonNull("rate") ? i.get("rate").asDouble() : null,
                    i.hasNonNull("error_latency_ms") ? i.get("error_latency_ms").asDouble() : null,
                    i.hasNonNull("multiplier") ? i.get("multiplier").asDouble() : null,
                    i.hasNonNull("factor") ? i.get("factor").asInt() : null, i.get("weakness")));
        }
        return new DemoScenario(root.path("name").asText(), LocalDate.parse(root.path("day").asText()),
                root.path("requests").asInt(), root.path("users").asInt(), List.copyOf(traffic), List.copyOf(incidents));
    }
}
