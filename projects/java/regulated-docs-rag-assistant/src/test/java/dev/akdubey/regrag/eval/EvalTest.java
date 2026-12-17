package dev.akdubey.regrag.eval;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import dev.akdubey.regrag.TestEngines;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Metric formulas on hand-worked rankings, the gate rules, the golden set file and the command line exit codes.
 *
 * @author Animesh Kumar Dubey
 */
class EvalTest {

    private static final List<String> RANKED = List.of("a", "x", "b", "y", "z");
    private static final Set<String> REL = Set.of("a", "b", "c");

    @Test
    void retrievalMetricsByHand() {
        assertThat(Metrics.recallAtK(RANKED, REL, 1)).isCloseTo(1 / 3.0, within(1e-12));
        assertThat(Metrics.recallAtK(RANKED, REL, 3)).isCloseTo(2 / 3.0, within(1e-12));
        assertThat(Metrics.precisionAtK(RANKED, REL, 5)).isCloseTo(2 / 5.0, within(1e-12));
        assertThat(Metrics.reciprocalRank(RANKED, Set.of("b"), 10)).isCloseTo(1 / 3.0, within(1e-12));
        assertThat(Metrics.reciprocalRank(RANKED, Set.of("q"), 10)).isZero();
        double dcg = 1 + 1 / (Math.log(4) / Math.log(2));
        double idcg = 1 + 1 / (Math.log(3) / Math.log(2)) + 1 / (Math.log(4) / Math.log(2));
        assertThat(Metrics.ndcgAtK(RANKED, REL, 10)).isCloseTo(dcg / idcg, within(1e-12));
        assertThat(Metrics.recallAtK(RANKED, Set.of(), 5)).isZero();
    }

    @Test
    void percentileIsNearestRank() {
        List<Double> v = List.of(5.0, 1.0, 3.0, 2.0, 4.0);
        assertThat(Metrics.percentile(v, 50)).isEqualTo(3.0);
        assertThat(Metrics.percentile(v, 95)).isEqualTo(5.0);
        assertThat(Metrics.percentile(List.of(), 50)).isZero();
    }

    private static Map<String, Object> report(double recall5, double hallucination, double refusalRecall) {
        return Map.of("config", Map.of("ask_mode", "hybrid"),
                "retrieval", Map.of("hybrid", Map.of("recall@5", recall5)),
                "answer", Map.of("hallucination_rate_residual", hallucination, "refusal_recall", refusalRecall));
    }

    @Test
    void gateAllowsSmallNoiseButFailsOnRealRegressions() {
        Map<String, Object> base = report(0.94, 0.0, 0.94);
        assertThat(EvalGate.check(report(0.93, 0.01, 0.94), base).passed()).isTrue();
        assertThat(EvalGate.check(report(0.90, 0.0, 0.94), base).passed()).isFalse();
        assertThat(EvalGate.check(report(0.94, 0.05, 0.94), base).passed()).isFalse();
        EvalGate.Verdict v = EvalGate.check(report(0.94, 0.0, 0.88), base);
        assertThat(v.passed()).isFalse();
        assertThat(v.lines()).anyMatch(l -> l.startsWith("FAIL refusal_recall")).last().isEqualTo("GATE FAILED");
    }

    @Test
    void goldenSetHasTheDocumentedShape() {
        List<GoldenItem> items = GoldenItem.load(TestEngines.GOLDEN, EvalCli.mapper());
        assertThat(items).hasSize(79);
        assertThat(items.stream().filter(GoldenItem::answerable)).hasSize(62);
        assertThat(items.stream().filter(i -> i.asOf() != null)).hasSize(3);
        assertThat(items.stream().filter(i -> !i.answerable()).map(GoldenItem::expectedRefusal))
                .containsOnly("NO_EVIDENCE", "OUT_OF_SCOPE", "REQUIRES_PROFESSIONAL_ADVICE", "PII_DETECTED");
    }

    @Test
    void cliRunWritesAReportAndTheGatePassesTheDefaultAndFailsTheDegradedConfiguration(@TempDir Path tmp)
            throws Exception {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        PrintStream out = new PrintStream(buf, true, StandardCharsets.UTF_8);
        Path report = tmp.resolve("report.json");
        assertThat(EvalCli.run(new String[] {"eval", "run", "--k", "5", "--out", report.toString()}, out)).isZero();
        assertThat(Files.readString(report)).contains("\"hallucination_rate_pre\"").contains("\"per_question\"");
        assertThat(buf.toString(StandardCharsets.UTF_8)).contains("hybrid").contains("refusal_recall");
        assertThat(EvalCli.run(new String[] {"gate", "--baseline", report.toString(), "--report", report.toString()},
                out)).isZero();
        assertThat(EvalCli.run(new String[] {"gate", "--baseline", report.toString(), "--config", "degraded"}, out))
                .isEqualTo(1);
        assertThat(buf.toString(StandardCharsets.UTF_8)).contains("GATE FAILED");
        assertThat(EvalCli.run(new String[] {"frobnicate"}, out)).isEqualTo(2);
        assertThat(EvalCli.run(new String[] {"gate"}, out)).isEqualTo(2);
    }
}
