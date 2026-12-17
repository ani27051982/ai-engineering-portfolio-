package dev.akdubey.llmobs.demo;

import dev.akdubey.llmobs.offline.DatasetItem;
import dev.akdubey.llmobs.offline.TracedCall;
import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.IdGenerator;
import dev.akdubey.llmobs.sdk.InMemorySpanExporter;
import dev.akdubey.llmobs.sdk.Redactor;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.sdk.Tracer;
import dev.akdubey.llmobs.sdk.Units;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Generates the demo day's traffic with the SDK and the stand-in model on a simulated clock, following the choice
 * rules of {@code data/scenarios/demo_day.yaml} (every choice is a {@code unit()} of a fixed key), so the spans,
 * and every number computed from them, are the same on each run and in both implementations.
 *
 * @author Animesh Kumar Dubey
 */
public final class DemoTraffic {

    /** One generated request: its index, app, variant, item and whether its model call failed. */
    public record Request(int index, Instant start, String app, String route, String variant, String itemId,
                          boolean failed, List<SpanData> spans) {
    }

    private final DemoScenario scenario;
    private final StandInSpec spec;
    private final Map<String, List<DatasetItem>> itemsByRoute = new LinkedHashMap<>();

    public DemoTraffic(DemoScenario scenario, StandInSpec spec, List<DatasetItem> items) {
        this.scenario = scenario;
        this.spec = spec;
        items.forEach(i -> itemsByRoute.computeIfAbsent(i.route(), k -> new ArrayList<>()).add(i));
    }

    public List<Request> generate() {
        TimeSource.Simulated clock = new TimeSource.Simulated(scenario.dayStart());
        InMemorySpanExporter exporter = new InMemorySpanExporter();
        Tracer base = new Tracer(exporter, clock, IdGenerator.deterministic(scenario.name()), new Redactor(), Map.of());
        List<Request> out = new ArrayList<>();
        for (int i = 0; i < scenario.requests(); i++) {
            Instant start = scenario.dayStart().plusSeconds((long) i * 86_400L / scenario.requests());
            clock.advanceTo(start);
            DemoScenario.Traffic t = pickTraffic(i);
            String variant = pick(t.variants(), Units.unit("demo|" + i + "|variant"));
            List<DatasetItem> items = itemsByRoute.get(t.route());
            DatasetItem item = items.get((int) Math.floor(Units.unit("demo|" + i + "|item") * items.size()));
            String user = "user-" + ((int) Math.floor(Units.unit("demo|" + i + "|user") * scenario.users()) + 1);
            Map<String, String> hints = incidentHints(i, t.app(), start);
            Duration step = "rag.answer".equals(t.route())
                    ? Duration.ofMillis(30 + (long) Math.floor(Units.unit("demo|" + i + "|retrieval") * 30))
                    : Duration.ofMillis(20 + (long) Math.floor(Units.unit("demo|" + i + "|tool") * 20));
            exporter.clear();
            TracedCall call = new TracedCall(spec, base.withAttributes(Map.of(Attr.APP, t.app())), clock);
            TracedCall.Outcome o = call.run(t.app(), variant, item,
                    new TracedCall.Options(Integer.toString(i), hints, user, step, Map.of(Attr.VARIANT, variant)));
            out.add(new Request(i, start, t.app(), t.route(), variant, item.id(), o.failed(), exporter.spans()));
        }
        return out;
    }

    private DemoScenario.Traffic pickTraffic(int i) {
        double u = Units.unit("demo|" + i + "|app");
        double cum = 0;
        for (DemoScenario.Traffic t : scenario.traffic()) {
            cum += t.weight();
            if (u < cum) {
                return t;
            }
        }
        return scenario.traffic().getLast();
    }

    static String pick(Map<String, Double> weights, double u) {
        double cum = 0;
        String last = null;
        for (Map.Entry<String, Double> e : weights.entrySet()) {
            cum += e.getValue();
            last = e.getKey();
            if (u < cum) {
                return e.getKey();
            }
        }
        return last;
    }

    private Map<String, String> incidentHints(int i, String app, Instant start) {
        LocalTime t = LocalTime.ofInstant(start, ZoneOffset.UTC);
        Map<String, String> hints = new LinkedHashMap<>();
        for (DemoScenario.Incident inc : scenario.incidents()) {
            if (!inc.appliesAt(app, t)) {
                continue;
            }
            switch (inc.type()) {
                case "errors" -> {
                    if (Units.unit("demo|" + i + "|error") < inc.rate()) {
                        hints.put("fail_latency_ms", plain(inc.errorLatencyMs()));
                    }
                }
                case "latency_spike" -> hints.put("latency_multiplier", plain(inc.multiplier()));
                case "verbose" -> hints.put("verbose_factor", Integer.toString(inc.factor()));
                case "weakness" -> {
                    hints.put("incident_weakness", inc.weakness().path("type").asText());
                    hints.put("incident_rate", plain(inc.weakness().path("rate").asDouble(1.0)));
                }
                default -> throw new IllegalArgumentException("unknown incident type " + inc.type());
            }
        }
        return hints;
    }

    private static String plain(double v) {
        return BigDecimal.valueOf(v).toPlainString();
    }
}
