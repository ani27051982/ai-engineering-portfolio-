package dev.akdubey.regrag.eval;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The CI gate. Compared with a baseline report it fails when recall@5 of the retrieval mode the configuration
 * answers with drops by more than 0.02, the residual hallucination rate rises by more than 0.02, or refusal recall
 * drops at all (the thresholds of {@code data/SPEC.md}).
 *
 * @author Animesh Kumar Dubey
 */
public final class EvalGate {

    public static final double RECALL_TOLERANCE = 0.02;
    public static final double HALLUCINATION_TOLERANCE = 0.02;

    /** The verdict: passed, and one line per check (with the numbers) for the CI log. */
    public record Verdict(boolean passed, List<String> lines) {
    }

    private EvalGate() {
    }

    public static Verdict check(Map<String, Object> report, Map<String, Object> baseline) {
        List<String> lines = new ArrayList<>();
        boolean ok = true;
        double recall = recall5(report);
        double baseRecall = recall5(baseline);
        boolean recallOk = recall >= baseRecall - RECALL_TOLERANCE - 1e-9;
        lines.add(line(recallOk, "recall@5 (" + mode(report) + ")", recall, baseRecall, "may drop by 0.02"));
        ok &= recallOk;
        double hall = number(report, "answer", "hallucination_rate_residual");
        double baseHall = number(baseline, "answer", "hallucination_rate_residual");
        boolean hallOk = hall <= baseHall + HALLUCINATION_TOLERANCE + 1e-9;
        lines.add(line(hallOk, "hallucination_rate_residual", hall, baseHall, "may rise by 0.02"));
        ok &= hallOk;
        double ref = number(report, "answer", "refusal_recall");
        double baseRef = number(baseline, "answer", "refusal_recall");
        boolean refOk = ref >= baseRef - 1e-9;
        lines.add(line(refOk, "refusal_recall", ref, baseRef, "may not drop"));
        ok &= refOk;
        lines.add(ok ? "GATE PASSED" : "GATE FAILED");
        return new Verdict(ok, lines);
    }

    private static String line(boolean ok, String name, double value, double base, String rule) {
        return String.format("%s %-34s %.4f (baseline %.4f, %s)", ok ? "PASS" : "FAIL", name, value, base, rule);
    }

    @SuppressWarnings("unchecked")
    private static String mode(Map<String, Object> report) {
        return String.valueOf(((Map<String, Object>) report.get("config")).get("ask_mode"));
    }

    @SuppressWarnings("unchecked")
    private static double recall5(Map<String, Object> report) {
        Map<String, Object> retrieval = (Map<String, Object>) report.get("retrieval");
        return ((Number) ((Map<String, Object>) retrieval.get(mode(report))).get("recall@5")).doubleValue();
    }

    @SuppressWarnings("unchecked")
    private static double number(Map<String, Object> report, String section, String key) {
        return ((Number) ((Map<String, Object>) report.get(section)).get(key)).doubleValue();
    }
}
