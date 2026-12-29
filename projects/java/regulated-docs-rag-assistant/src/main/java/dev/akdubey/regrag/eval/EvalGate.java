package dev.akdubey.regrag.eval;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The CI gate (the rules of {@code data/SPEC.md}). Compared with a baseline report it fails when one of these moves the
 * wrong way by more than 0.02: recall@5 of the retrieval mode the configuration answers with, the hallucination rate
 * before and after the citation check, the false refusal rate, key fact recall. Refusal recall may not drop at all.
 * Reports over different questions or another corpus cannot be compared, which is neither a pass nor a fail.
 *
 * @author Animesh Kumar Dubey
 */
public final class EvalGate {

    public static final double TOLERANCE = 0.02;

    /** The verdict: comparable, passed, and one line per check (with the numbers) for the CI log. */
    public record Verdict(boolean comparable, boolean passed, List<String> lines) {
    }

    private EvalGate() {
    }

    public static Verdict check(Map<String, Object> report, Map<String, Object> baseline) {
        List<String> differences = new ArrayList<>();
        for (String count : List.of("items", "answerable", "unanswerable")) {
            differ(differences, "counts." + count, (long) number(report, "counts", count),
                    (long) number(baseline, "counts", count));
        }
        differ(differences, "corpus_version", report.get("corpus_version"), baseline.get("corpus_version"));
        if (!differences.isEmpty()) {
            differences.add("GATE NOT RUN: the report and the baseline cannot be compared");
            return new Verdict(false, false, differences);
        }
        List<String> lines = new ArrayList<>();
        boolean ok = mayDrop(lines, "recall@5 (" + mode(report) + ")", recall5(report), recall5(baseline), TOLERANCE);
        ok &= mayRise(lines, "hallucination_rate_residual", report, baseline);
        ok &= mayRise(lines, "hallucination_rate_pre", report, baseline);
        ok &= mayDrop(lines, "refusal_recall", number(report, "answer", "refusal_recall"),
                number(baseline, "answer", "refusal_recall"), 0);
        ok &= mayRise(lines, "false_refusal_rate", report, baseline);
        ok &= mayDrop(lines, "key_fact_recall", number(report, "answer", "key_fact_recall"),
                number(baseline, "answer", "key_fact_recall"), TOLERANCE);
        lines.add(ok ? "GATE PASSED" : "GATE FAILED");
        return new Verdict(true, ok, lines);
    }

    private static void differ(List<String> out, String name, Object value, Object base) {
        if (!Objects.equals(value, base)) {
            out.add("DIFFERENT " + name + ": " + value + " (baseline " + base + ")");
        }
    }

    private static boolean mayRise(List<String> lines, String name, Map<String, Object> report,
            Map<String, Object> baseline) {
        double value = number(report, "answer", name);
        double base = number(baseline, "answer", name);
        boolean ok = value <= base + TOLERANCE + 1e-9;
        lines.add(line(ok, name, value, base, "may rise by 0.02"));
        return ok;
    }

    private static boolean mayDrop(List<String> lines, String name, double value, double base, double tolerance) {
        boolean ok = value >= base - tolerance - 1e-9;
        lines.add(line(ok, name, value, base, tolerance == 0 ? "may not drop" : "may drop by 0.02"));
        return ok;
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
        Object value = report.get(section) instanceof Map<?, ?> m ? m.get(key) : null;
        if (!(value instanceof Number n)) {
            throw new IllegalArgumentException("the report has no number " + section + "." + key);
        }
        return n.doubleValue();
    }
}
