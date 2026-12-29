package dev.akdubey.llmobs.offline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.evals.EvalInput;
import dev.akdubey.llmobs.evals.Evaluators;
import dev.akdubey.llmobs.evals.Verdict;
import dev.akdubey.llmobs.query.MetricsSummary;
import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.IdGenerator;
import dev.akdubey.llmobs.sdk.InMemorySpanExporter;
import dev.akdubey.llmobs.sdk.Redactor;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.SpanExporter;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.sdk.Tracer;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.SpanSelector;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An offline evaluation run ({@code evals run}): every dataset item goes through the instrumented SDK with one
 * stand-in variant, so the run produces ordinary traces that can be sent to a collector. The ids are seeded with
 * {@code offline-<variant>}, so a run is reproducible; a run that is sent to a collector adds its start time, because
 * a collector keeps the first span of an id and would drop the second run. Every item is evaluated (no sampling) with
 * its route's evaluators plus reference_match. The report (format in {@code docs/contract.md}) compares quality, cost
 * and latency per route and overall, and is the input of the regression gate.
 *
 * @author Animesh Kumar Dubey
 */
public final class OfflineRunner {

    private static final Logger log = LoggerFactory.getLogger(OfflineRunner.class);

    /** The {@code app.name} of offline spans; live metrics and alert rules leave it out. */
    public static final String APP = SpanSelector.OFFLINE_APP;

    private final StandInSpec spec;
    private final Evaluators evaluators;
    private final PriceTable prices;
    private final ObjectMapper json = new ObjectMapper();

    public OfflineRunner(StandInSpec spec, Evaluators evaluators, PriceTable prices) {
        this.spec = spec;
        this.evaluators = evaluators;
        this.prices = prices;
    }

    public ObjectNode run(String dataset, List<DatasetItem> items, String variant, Instant createdAt,
                          SpanExporter forward) {
        StandInSpec.Variant v = spec.variant(variant);
        String runId = "offline-" + variant;
        // The simulated clock starts when the run starts; each item starts when the previous one ended.
        TimeSource.Simulated clock = new TimeSource.Simulated(createdAt);
        InMemorySpanExporter exporter = new InMemorySpanExporter();
        Map<String, Object> resource = new LinkedHashMap<>();
        resource.put(Attr.APP, APP);
        resource.put(Attr.VARIANT, variant);
        resource.put(Attr.RUN_ID, runId);
        String seed = forward == null ? runId : runId + "|" + Num.iso(createdAt);
        Tracer tracer = new Tracer(exporter, clock, IdGenerator.deterministic(seed), new Redactor(), resource);
        TracedCall call = new TracedCall(spec, tracer, clock);

        ArrayNode itemsOut = json.createArrayNode();
        List<Row> rows = new ArrayList<>();
        for (DatasetItem item : items) {
            exporter.clear();
            call.runModelCallOnly(variant, item, new TracedCall.Options("offline", Map.of(), null, Duration.ZERO,
                    Map.of(Attr.DATASET_ITEM, item.id())));
            List<SpanData> spans = exporter.spans();
            if (forward != null) {
                spans.forEach(forward::export);
            }
            SpanData llm = spans.stream().filter(s -> "llm".equals(s.kind())).findFirst().orElseThrow();
            Object redacted = llm.attributes().get(Attr.REDACTIONS_COMPLETION);
            double latency = Num.nanosToMs(llm.endTimeUnixNano() - llm.startTimeUnixNano());
            EvalInput in = new EvalInput(item.route(), llm.prompt(), llm.completion(), llm.retrievedContext(), latency,
                    redacted instanceof Number n ? n.longValue() : 0L, item.expectRefusal(), item.expected());
            List<String> names = new ArrayList<>(evaluators.settings().route(item.route()).evaluators());
            names.add("reference_match");
            Map<String, Verdict> verdicts = evaluators.run(names, in);
            long inTok = ((Number) llm.attributes().get(Attr.GEN_AI_INPUT_TOKENS)).longValue();
            long outTok = ((Number) llm.attributes().get(Attr.GEN_AI_OUTPUT_TOKENS)).longValue();
            BigDecimal cost = prices.cost(v.model(), inTok, outTok);
            boolean passed = verdicts.entrySet().stream()
                    .filter(e -> !"latency_slo".equals(e.getKey())).allMatch(e -> e.getValue().passed());
            Row row = new Row(item, passed, latency, inTok, outTok, cost, llm.traceId(), llm.completion(), verdicts);
            rows.add(row);
            itemsOut.add(row.toJson(json));
        }
        if (forward != null) {
            forward.flush();
        }
        ObjectNode report = json.createObjectNode();
        report.put("run_id", runId);
        // The dataset's file name, as the Python implementation reports it.
        report.put("dataset", Path.of(dataset).getFileName().toString());
        report.put("variant", variant);
        report.put("model", v.model());
        report.put("created_at", Num.iso(createdAt));
        report.set("summary", summary(rows));
        ObjectNode byRoute = report.putObject("by_route");
        Map<String, List<Row>> grouped = new TreeMap<>();
        rows.forEach(r -> grouped.computeIfAbsent(r.item().route(), k -> new ArrayList<>()).add(r));
        grouped.forEach((route, rs) -> byRoute.set(route, summary(rs)));
        report.set("items", itemsOut);
        log.info("offline run finished run_id={} items={} pass_rate={} cost_usd={}", runId, rows.size(),
                report.path("summary").path("pass_rate").asText(), report.path("summary").path("cost_usd").asText());
        return report;
    }

    record Row(DatasetItem item, boolean passed, double latencyMs, long inputTokens, long outputTokens,
               BigDecimal cost, String traceId, String completion, Map<String, Verdict> verdicts) {

        ObjectNode toJson(ObjectMapper json) {
            ObjectNode n = json.createObjectNode();
            n.put("id", item.id());
            n.put("route", item.route());
            n.put("passed", passed);
            n.put("latency_ms", latencyMs);
            n.put("input_tokens", inputTokens);
            n.put("output_tokens", outputTokens);
            n.put("cost_usd", Num.money(cost));
            n.put("trace_id", traceId);
            n.put("completion", completion);
            ArrayNode results = n.putArray("results");
            verdicts.forEach((name, v) -> {
                ObjectNode r = results.addObject();
                r.put("evaluator", name);
                r.put("passed", v.passed());
                r.put("score", v.score());
                r.put("reason", v.reason());
            });
            return n;
        }
    }

    ObjectNode summary(List<Row> rows) {
        ObjectNode s = json.createObjectNode();
        long passed = rows.stream().filter(Row::passed).count();
        s.put("items", rows.size());
        s.put("items_passed", passed);
        s.put("pass_rate", Num.rate(passed, rows.size()));
        Map<String, int[]> evals = new TreeMap<>();
        List<Double> judge = new ArrayList<>();
        BigDecimal cost = BigDecimal.ZERO;
        long in = 0;
        long out = 0;
        for (Row r : rows) {
            r.verdicts().forEach((name, v) -> {
                int[] c = evals.computeIfAbsent(name, k -> new int[2]);
                c[0]++;
                if (v.passed()) {
                    c[1]++;
                }
                if ("llm_judge".equals(name) && v.score() != null) {
                    judge.add(v.score());
                }
            });
            // One item without a price makes the total unknown; a sum of the rest would look cheaper than it is.
            cost = cost == null || r.cost() == null ? null : cost.add(r.cost());
            in += r.inputTokens();
            out += r.outputTokens();
        }
        ObjectNode e = s.putObject("evaluators");
        evals.forEach((name, c) -> {
            ObjectNode x = e.putObject(name);
            x.put("total", c[0]);
            x.put("passed", c[1]);
            x.put("pass_rate", Num.rate(c[1], c[0]));
        });
        if (judge.isEmpty()) {
            s.putNull("judge_mean_score");
        } else {
            s.put("judge_mean_score", Num.round(judge.stream().mapToDouble(Double::doubleValue).sum() / judge.size(), 4));
        }
        s.put("cost_usd", Num.money(cost));
        s.put("input_tokens", in);
        s.put("output_tokens", out);
        s.set("latency_ms", json.valueToTree(MetricsSummary.percentiles(
                rows.stream().map(Row::latencyMs).sorted().toList())));
        return s;
    }
}
