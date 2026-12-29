package dev.akdubey.llmobs.demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.alerts.AlertEngine;
import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.IngestResult;
import dev.akdubey.llmobs.query.MetricsSummary;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.SpanWire;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.store.AlertRecord;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import java.time.Clock;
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
 * Plays the demo day into a collector in-process: generated spans go through the real ingest path (wire JSON,
 * schema validation, pricing, idempotent store), every stored span is evaluated online, and the alert engine is
 * evaluated every simulated minute from 00:01 to 24:00. The report it returns holds the numbers the README quotes.
 *
 * @author Animesh Kumar Dubey
 */
public final class DemoRunner {

    private static final Logger log = LoggerFactory.getLogger(DemoRunner.class);
    private static final int BATCH = 100;

    private final DemoScenario scenario;
    private final DemoTraffic traffic;
    private final Collector collector;
    private final OnlineEvaluator evaluator;
    private final AlertEngine alerts;
    private final ObjectMapper json = new ObjectMapper();

    public DemoRunner(DemoScenario scenario, DemoTraffic traffic, Collector collector, OnlineEvaluator evaluator,
                      AlertEngine alerts) {
        this.scenario = scenario;
        this.traffic = traffic;
        this.collector = collector;
        this.evaluator = evaluator;
        this.alerts = alerts;
    }

    public Map<String, Object> run() {
        long t0 = System.nanoTime();
        List<DemoTraffic.Request> requests = traffic.generate();
        List<SpanData> spans = new ArrayList<>();
        requests.forEach(r -> spans.addAll(r.spans()));
        int accepted = 0;
        int rejected = 0;
        for (int i = 0; i < spans.size(); i += BATCH) {
            ObjectNode batch = SpanWire.batch(json, SpanWire.resource("demo-traffic"),
                    spans.subList(i, Math.min(spans.size(), i + BATCH)));
            IngestResult r = collector.ingest(batch, "demo-batch-" + (i / BATCH));
            accepted += r.accepted();
            rejected += r.rejected().size();
        }
        Store store = collector.store();
        // Evaluate synchronously, so the alert windows below see every verdict (idempotent if a listener or the
        // Kafka consumer evaluates the same spans too).
        List<StoredSpan> stored = new ArrayList<>();
        for (DemoTraffic.Request r : requests) {
            stored.addAll(store.trace(r.spans().getFirst().traceId()));
        }
        evaluator.evaluateAll(stored);

        List<Map<String, Object>> timeline = new ArrayList<>();
        Instant day = scenario.dayStart();
        for (int minute = 1; minute <= 1440; minute++) {
            Instant at = day.plus(Duration.ofMinutes(minute));
            for (AlertEngine.Transition t : alerts.evaluate(at)) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("at", Num.iso(at));
                m.putAll(t.toJson());
                timeline.add(m);
            }
        }
        long ms = (System.nanoTime() - t0) / 1_000_000;
        log.info("demo finished requests={} spans={} accepted={} rejected={} transitions={} elapsed_ms={}",
                requests.size(), spans.size(), accepted, rejected, timeline.size(), ms);
        return report(requests, spans, accepted, rejected, timeline, store);
    }

    /**
     * The demo report, in the same shape (and, for the same inputs, with the same numbers) as the Python
     * implementation's, so the two can be compared key by key. Keys are in alphabetical order.
     */
    private Map<String, Object> report(List<DemoTraffic.Request> requests, List<SpanData> spans, int accepted,
                                       int rejected, List<Map<String, Object>> timeline, Store store) {
        MetricsSummary metrics = new MetricsSummary(store, Clock.systemUTC());
        // The day's own newest span, not "newest until now": the numbers must not depend on today's date.
        Instant end = TimeSource.toInstant(spans.stream().mapToLong(SpanData::endTimeUnixNano).max().orElseThrow());
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("alert_timeline", timeline);
        r.put("alerts", store.alerts(null, null, 1000).stream().map(AlertRecord::toJson).toList());
        Map<String, Map<String, Object>> apps = new TreeMap<>();
        for (DemoTraffic.Request q : requests) {
            Map<String, Object> a = apps.computeIfAbsent(q.app(), k -> {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("errors", 0);
                m.put("requests", 0);
                return m;
            });
            a.merge("errors", q.failed() ? 1 : 0, (x, y) -> (Integer) x + (Integer) y);
            a.merge("requests", 1, (x, y) -> (Integer) x + (Integer) y);
        }
        r.put("apps", apps);
        r.put("day", scenario.day().toString());
        Map<String, Object> exporter = new LinkedHashMap<>();
        exporter.put("dropped", 0);
        exporter.put("rejected", rejected);
        exporter.put("sent", accepted + rejected);
        r.put("exporter", exporter);
        r.put("metrics_1d_by_model", metrics.summary("1d", "model", end));
        r.put("metrics_1d_by_route", metrics.summary("1d", "route", end));
        r.put("metrics_1h_by_model_at_13_30", metrics.summary("1h", "model",
                scenario.dayStart().plus(Duration.ofHours(13).plusMinutes(30))));
        r.put("requests", requests.size());
        r.put("scenario", scenario.name());
        r.put("spans", spans.size());
        Map<String, Integer> byKind = new TreeMap<>();
        spans.forEach(sp -> byKind.merge(sp.kind(), 1, Integer::sum));
        r.put("spans_by_kind", byKind);
        return r;
    }
}
