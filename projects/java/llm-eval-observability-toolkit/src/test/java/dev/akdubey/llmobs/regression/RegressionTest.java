package dev.akdubey.llmobs.regression;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.cli.LocalToolkit;
import dev.akdubey.llmobs.config.GateThresholds;
import dev.akdubey.llmobs.offline.DatasetItem;
import dev.akdubey.llmobs.offline.Gate;
import dev.akdubey.llmobs.query.TraceQueries;
import dev.akdubey.llmobs.support.Goldens;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

/**
 * Regression goldens: the three offline reports, both gate verdicts, the demo day report and the detail of the
 * demo's first trace. Each is compared with this build's golden (exact) and with the Python implementation's
 * golden (same numbers; only free-text reasons, wall-clock times and SDK identity attributes may differ).
 *
 * <p>Regenerate this build's goldens after an intended change: {@code make goldens}, which runs
 * {@code mvn -B -o test -Dtest=RegressionTest -Dllmobs.updateGoldens=true}.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("regression")
class RegressionTest {

    private static final Instant CREATED = Instant.parse("2026-12-01T00:00:00Z");
    /** Fields the two implementations may word or stamp differently. */
    private static final Set<String> FREE_TEXT = Set.of("reason", "created_at", "evaluated_at");
    /** Span attributes that identify the SDK (and its token estimate), not the call. */
    private static final Set<String> SDK_ATTRIBUTES = Set.of("sdk.name", "sdk.version", "llmobs.tokens_estimated");

    private static LocalToolkit demo;
    private static Map<String, Object> demoReport;

    @BeforeAll
    static void playDemoDay() {
        demo = LocalToolkit.create(Clock.fixed(Instant.parse("2026-12-02T00:00:00Z"), ZoneOffset.UTC));
        demoReport = demo.demoRunner().run();
    }

    private static ObjectNode offline(String variant) {
        return LocalToolkit.create(Clock.systemUTC()).offlineRunner().run(DatasetItem.DEFAULT_DATASET,
                DatasetItem.load(DatasetItem.DEFAULT_DATASET), variant, CREATED, null);
    }

    private static void sameAsPython(String pythonGolden, Object actual, Set<String> ignored) {
        JsonNode mine = Goldens.JSON.valueToTree(actual);
        List<String> diffs = Goldens.differences(Goldens.read("python/" + pythonGolden), mine, ignored);
        assertThat(diffs).as("differences from the Python golden %s", pythonGolden).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"pro", "lite", "lite-v2"})
    void offlineReports(String variant) {
        ObjectNode report = offline(variant);
        Goldens.check("offline_" + variant + ".json", Goldens.without(report, "created_at"));
        sameAsPython("offline_" + variant + ".json", report, FREE_TEXT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"lite", "lite-v2"})
    void gateVerdicts(String candidate) {
        Map<String, Object> verdict = new Gate(GateThresholds.load()).compare(offline("pro"), offline(candidate));
        Goldens.check("gate_" + candidate + ".json", verdict);
        sameAsPython("gate_" + candidate + ".json", verdict, FREE_TEXT);
        assertThat(verdict.get("passed")).isEqualTo("lite-v2".equals(candidate));
    }

    @Test
    void demoDay() {
        Goldens.check("demo_day.json", demoReport);
        sameAsPython("demo_day.json", demoReport, FREE_TEXT);
        assertThat(demoReport.get("requests")).isEqualTo(1440);
    }

    /**
     * The service seeds the demo day and then the offline runs with one judge cache (DemoSeeder). Verdicts the
     * demo cached must not change the offline reports: same goldens as on a fresh cache.
     */
    @ParameterizedTest
    @ValueSource(strings = {"pro", "lite", "lite-v2"})
    void offlineReportsAfterTheDemoDayShareTheJudgeCache(String variant) {
        ObjectNode report = demo.offlineRunner().run(DatasetItem.DEFAULT_DATASET,
                DatasetItem.load(DatasetItem.DEFAULT_DATASET), variant, CREATED, null);
        List<String> diffs = Goldens.differences(Goldens.read("offline_" + variant + ".json"),
                Goldens.without(report, "created_at"), Set.of());
        assertThat(diffs).isEmpty();
    }

    @Test
    void firstDemoTrace() {
        Map<String, Object> trace = new TraceQueries(demo.store()).trace("28d4579ca4464ca56a75b5e96d229ee6")
                .orElseThrow();
        Goldens.check("demo_trace_0.json", trace);
        Set<String> ignored = new java.util.HashSet<>(FREE_TEXT);
        ignored.addAll(SDK_ATTRIBUTES);
        sameAsPython("demo_trace_0.json", trace, ignored);
    }
}
