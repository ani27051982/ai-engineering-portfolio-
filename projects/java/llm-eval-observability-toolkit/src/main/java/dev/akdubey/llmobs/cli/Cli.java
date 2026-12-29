package dev.akdubey.llmobs.cli;

import ch.qos.logback.classic.Level;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.config.GateThresholds;
import dev.akdubey.llmobs.demo.DemoScenario;
import dev.akdubey.llmobs.demo.DemoTraffic;
import dev.akdubey.llmobs.offline.DatasetItem;
import dev.akdubey.llmobs.offline.Gate;
import dev.akdubey.llmobs.sdk.BatchingHttpExporter;
import dev.akdubey.llmobs.sdk.HttpTransport;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.SpanWire;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.LoggerFactory;

/**
 * The command line (the jar's arguments or {@code make} targets):
 *
 * <pre>
 * evals run  --variant pro|lite|lite-v2 [--dataset data/datasets/offline_eval.jsonl] [--out report.json]
 *            [--collector http://localhost:8080] [--api-key KEY]
 * evals gate --baseline base.json --candidate cand.json [--out gate.json]   exit 0 pass, 1 fail, 2 bad input
 * demo       [--out demo-report.json] [--collector http://localhost:8080] [--api-key KEY]
 * </pre>
 *
 * Without {@code --collector} everything runs in-process on an in-memory store. With it, spans go to the
 * collector over HTTP through the SDK exporter (and the offline report is stored with {@code POST /v1/offline/runs};
 * the demo drives {@code POST /v1/alerts/evaluate} for every simulated minute).
 *
 * @author Animesh Kumar Dubey
 */
public final class Cli {

    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    /** Requests between synchronous flushes while replaying the demo day against a collector. */
    static final int REPLAY_FLUSH_EVERY = 20;

    private Cli() {
    }

    public static boolean handles(String first) {
        return "evals".equals(first) || "demo".equals(first);
    }

    public static int run(String[] args, PrintStream out, PrintStream err) {
        Map<String, String> opts = new HashMap<>();
        List<String> words = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--")) {
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                    opts.put(args[i].substring(2), "true");
                } else {
                    opts.put(args[i].substring(2), args[++i]);
                }
            } else {
                words.add(args[i]);
            }
        }
        quietLogs(opts.containsKey("verbose"));
        try {
            if (words.size() >= 2 && words.get(0).equals("evals") && words.get(1).equals("run")) {
                return evalsRun(opts, out);
            }
            if (words.size() >= 2 && words.get(0).equals("evals") && words.get(1).equals("gate")) {
                return evalsGate(opts, out, err);
            }
            if (!words.isEmpty() && words.get(0).equals("demo")) {
                return demo(opts, out);
            }
            err.println("usage: evals run --variant V | evals gate --baseline F --candidate F | demo");
            return 2;
        } catch (IllegalArgumentException | Gate.BadInputException | IOException e) {
            err.println("error: " + e.getMessage());
            return 2;
        } catch (RuntimeException e) {
            // Not 1: a CI job would read that as "the gate failed".
            err.println("error: " + e);
            return 2;
        }
    }

    private static void quietLogs(boolean verbose) {
        if (LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME) instanceof ch.qos.logback.classic.Logger root) {
            root.setLevel(verbose ? Level.INFO : Level.WARN);
        }
    }

    static int evalsRun(Map<String, String> opts, PrintStream out) throws IOException {
        String variant = require(opts, "variant");
        String dataset = opts.getOrDefault("dataset", DatasetItem.DEFAULT_DATASET);
        LocalToolkit kit = LocalToolkit.create(Clock.systemUTC());
        List<DatasetItem> items = Files.isReadable(Path.of(dataset))
                ? DatasetItem.parse(Files.readString(Path.of(dataset))) : DatasetItem.load(dataset);
        String collector = opts.get("collector");
        BatchingHttpExporter exporter = collector == null ? null : BatchingHttpExporter.create(
                URI.create(collector.replaceAll("/+$", "") + "/v1/traces"), opts.get("api-key"),
                SpanWire.resource("offline-eval"));
        ObjectNode report = kit.offlineRunner().run(dataset, items, variant, Instant.now(), exporter);
        if (exporter != null) {
            exporter.close();
            post(collector, "/v1/offline/runs", JSON.writeValueAsString(report), opts.get("api-key"));
        }
        write(opts.get("out"), report);
        JsonNode s = report.path("summary");
        out.printf("run %s: %d items, pass rate %s, judge mean %s, cost %s USD, p95 %s ms%n",
                report.path("run_id").asText(), s.path("items").asInt(), s.path("pass_rate").asText(),
                s.path("judge_mean_score").asText(), s.path("cost_usd").asText(),
                s.path("latency_ms").path("p95").asText());
        return 0;
    }

    static int evalsGate(Map<String, String> opts, PrintStream out, PrintStream err) throws IOException {
        JsonNode baseline = readReport(require(opts, "baseline"));
        JsonNode candidate = readReport(require(opts, "candidate"));
        Map<String, Object> verdict = new Gate(GateThresholds.load()).compare(baseline, candidate);
        write(opts.get("out"), JSON.valueToTree(verdict));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> checks = (List<Map<String, Object>>) verdict.get("checks");
        for (Map<String, Object> c : checks) {
            out.printf("%-4s %-28s baseline=%s candidate=%s change=%s limit=%s%n",
                    Boolean.TRUE.equals(c.get("passed")) ? "ok" : "FAIL", c.get("name"), c.get("baseline"),
                    c.get("candidate"), c.get("change"), c.get("limit"));
        }
        boolean passed = Boolean.TRUE.equals(verdict.get("passed"));
        out.println(passed ? "gate PASSED: " + verdict.get("candidate") + " vs " + verdict.get("baseline")
                : "gate FAILED: " + verdict.get("failures"));
        return passed ? 0 : 1;
    }

    static int demo(Map<String, String> opts, PrintStream out) throws IOException {
        String collector = opts.get("collector");
        if (collector != null) {
            return demoRemote(collector, opts.get("api-key"), opts.get("out"), out);
        }
        Map<String, Object> report = LocalToolkit.create(Clock.systemUTC()).demoRunner().run();
        write(opts.get("out"), JSON.valueToTree(report));
        out.println(JSON.writeValueAsString(report));
        return 0;
    }

    /** Sends the demo day to a running collector and evaluates its alerts minute by minute. */
    static int demoRemote(String collector, String apiKey, String outPath, PrintStream out) throws IOException {
        LocalToolkit kit = LocalToolkit.create(Clock.systemUTC());
        DemoScenario scenario = DemoScenario.load();
        List<DemoTraffic.Request> requests = new DemoTraffic(scenario, kit.spec(),
                DatasetItem.load(DatasetItem.DEFAULT_DATASET)).generate();
        BatchingHttpExporter exporter = BatchingHttpExporter.create(
                URI.create(collector.replaceAll("/+$", "") + "/v1/traces"), apiKey, SpanWire.resource("demo-traffic"));
        int spans = 0;
        int count = 0;
        for (DemoTraffic.Request r : requests) {
            for (SpanData s : r.spans()) {
                exporter.export(s);
                spans++;
            }
            // A replay produces a whole day in about a second, far faster than live traffic. Flushing every few
            // requests applies back pressure, so the bounded queue (which drops the oldest span when full, as
            // live instrumentation must) never overflows during the replay.
            if (++count % REPLAY_FLUSH_EVERY == 0) {
                exporter.flush();
            }
        }
        exporter.close();
        out.printf("sent %d spans of %d requests (dropped %d, rejected %d, failed %d)%n", exporter.sent(),
                requests.size(), exporter.dropped(), exporter.rejected(), exporter.failed());
        // Give the online evaluators (in-process worker or Kafka consumer) a moment to catch up.
        sleep(Duration.ofSeconds(5));
        ArrayNode timeline = JSON.createArrayNode();
        for (int minute = 1; minute <= 1440; minute++) {
            String at = scenario.dayStart().plus(Duration.ofMinutes(minute)).toString();
            String body = post(collector, "/v1/alerts/evaluate?at=" + URLEncoder.encode(at, StandardCharsets.UTF_8),
                    "", apiKey);
            JsonNode answer = JSON.readTree(body);
            for (JsonNode t : answer.path("transitions")) {
                ObjectNode entry = timeline.addObject();
                entry.set("at", answer.path("evaluated_at"));
                entry.setAll((ObjectNode) t);
            }
        }
        ObjectNode report = JSON.createObjectNode();
        report.put("scenario", "demo-day");
        report.put("collector", collector);
        report.put("requests", requests.size());
        report.put("spans", spans);
        ObjectNode exp = report.putObject("exporter");
        exp.put("sent", exporter.sent());
        exp.put("dropped", exporter.dropped());
        exp.put("rejected", exporter.rejected());
        exp.put("failed", exporter.failed());
        report.set("alert_timeline", timeline);
        report.set("alerts", JSON.readTree(get(collector, "/v1/alerts")).path("alerts"));
        report.set("metrics_1d_by_model", JSON.readTree(get(collector, "/v1/metrics/summary?window=1d&group_by=model")));
        report.set("metrics_1d_by_route", JSON.readTree(get(collector, "/v1/metrics/summary?window=1d&group_by=route")));
        write(outPath, report);
        out.printf("demo sent: requests=%d spans=%d alert_transitions=%d%n", requests.size(), spans, timeline.size());
        return 0;
    }

    private static String get(String base, String path) throws IOException {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        HttpRequest request = HttpRequest.newBuilder(URI.create(base.replaceAll("/+$", "") + path))
                .timeout(Duration.ofSeconds(30)).GET().build();
        try {
            HttpResponse<String> r = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() / 100 != 2) {
                throw new IOException("GET " + path + " returned HTTP " + r.statusCode() + ": " + r.body());
            }
            return r.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while calling GET " + path, e);
        }
    }

    private static String post(String base, String path, String body, String apiKey) throws IOException {
        Map<String, String> headers = new HashMap<>();
        headers.put("Content-Type", "application/json");
        if (apiKey != null) {
            headers.put("X-API-Key", apiKey);
        }
        HttpTransport.Response r = HttpTransport.jdk(Duration.ofSeconds(30))
                .post(URI.create(base.replaceAll("/+$", "") + path), headers, body);
        if (r.status() / 100 != 2) {
            throw new IOException("POST " + path + " returned HTTP " + r.status() + ": " + r.body());
        }
        return r.body();
    }

    private static JsonNode readReport(String path) throws IOException {
        try {
            return JSON.readTree(Files.readString(Path.of(path)));
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot read report " + path + ": " + e.getMessage());
        }
    }

    private static void write(String path, JsonNode node) throws IOException {
        if (path == null) {
            return;
        }
        Path p = Path.of(path);
        if (p.getParent() != null) {
            Files.createDirectories(p.getParent());
        }
        Files.writeString(p, JSON.writeValueAsString(node) + "\n");
    }

    private static String require(Map<String, String> opts, String name) {
        String v = opts.get(name);
        if (v == null || v.equals("true")) {
            throw new IllegalArgumentException("--" + name + " is required");
        }
        return v;
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
