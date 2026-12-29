package dev.akdubey.regrag.eval;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.akdubey.regrag.corpus.CorpusLoader;
import dev.akdubey.regrag.http.JdkHttpTransport;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.pipeline.EngineSettings;
import dev.akdubey.regrag.pipeline.Generators;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import dev.akdubey.regrag.retrieval.InMemoryChunkIndex;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The eval command line, run without Spring ({@code java -jar app.jar eval ...} or {@code make eval}):
 *
 * <pre>
 * eval run  [--k 5] [--config default|degraded] [--generator extractive] [--out report.json]
 *           [--corpus data/corpus] [--golden data/eval/golden.jsonl]
 * eval gate --baseline baselines/baseline.json [--report report.json | --config default|degraded]
 * </pre>
 *
 * {@code run} prints a metrics table and writes the JSON report. {@code gate} compares a report (or a fresh run)
 * with the baseline and exits 1 when it fails, 0 when it passes, 2 when the two cannot be compared or on an
 * error. The generator defaults to the configuration's own (extractive stand-in, or the misattributing stand-in for degraded); a real model is only
 * used with {@code --generator anthropic|openai} and its API key.
 *
 * @author Animesh Kumar Dubey
 */
public final class EvalCli {

    private EvalCli() {
    }

    public static void main(String[] args) {
        // Per-question pipeline logs are for the service; on the command line only the table matters.
        if (org.slf4j.LoggerFactory.getLogger("dev.akdubey.regrag") instanceof ch.qos.logback.classic.Logger l) {
            l.setLevel(ch.qos.logback.classic.Level.WARN);
        }
        System.exit(run(args, System.out));
    }

    /** Runs a command and returns the process exit code. */
    public static int run(String[] args, PrintStream out) {
        if (args.length > 0 && args[0].equals("eval")) {
            args = java.util.Arrays.copyOfRange(args, 1, args.length);
        }
        if (args.length == 0 || !List.of("run", "gate").contains(args[0])) {
            out.println("usage: eval run [--k 5] [--config default|degraded] [--out report.json]\n"
                    + "       eval gate --baseline baselines/baseline.json [--report report.json | --config NAME]");
            return 2;
        }
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) {
                out.println("bad argument: " + args[i]);
                return 2;
            }
            opts.put(args[i].substring(2), args[++i]);
        }
        ObjectMapper json = mapper();
        try {
            if (args[0].equals("run")) {
                Map<String, Object> report = evaluate(opts);
                printTable(report, out);
                if (opts.containsKey("out")) {
                    write(json, report, Path.of(opts.get("out")));
                    out.println("report written to " + opts.get("out"));
                }
                return 0;
            }
            if (!opts.containsKey("baseline")) {
                out.println("gate needs --baseline");
                return 2;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> baseline = json.readValue(Path.of(opts.get("baseline")).toFile(), Map.class);
            Map<String, Object> report;
            if (opts.containsKey("report")) {
                @SuppressWarnings("unchecked")
                Map<String, Object> read = json.readValue(Path.of(opts.get("report")).toFile(), Map.class);
                report = read;
            } else {
                report = evaluate(opts);
                printTable(report, out);
            }
            EvalGate.Verdict verdict = EvalGate.check(report, baseline);
            verdict.lines().forEach(out::println);
            return !verdict.comparable() ? 2 : verdict.passed() ? 0 : 1;
        } catch (IOException | RuntimeException e) {
            out.println("eval failed: " + e.getMessage());
            return 2;
        }
    }

    static Map<String, Object> evaluate(Map<String, String> opts) {
        String configName = opts.getOrDefault("config", "default");
        EngineSettings settings = EngineSettings.named(configName);
        String generatorName = opts.getOrDefault("generator",
                settings.generator().equals("auto") ? "extractive" : settings.generator());
        RagEngine engine = new RagEngine(settings, new HashingEmbedder(384), new InMemoryChunkIndex(),
                Generators.create(generatorName, System::getenv, new JdkHttpTransport()), EmbeddingCache.NONE,
                Clock.systemUTC());
        engine.load(CorpusLoader.loadFolder(Path.of(opts.getOrDefault("corpus", "data/corpus"))));
        List<GoldenItem> items = GoldenItem.load(Path.of(opts.getOrDefault("golden", "data/eval/golden.jsonl")),
                mapper());
        return EvalRunner.run(engine, items, Integer.parseInt(opts.getOrDefault("k", "5")), configName);
    }

    public static ObjectMapper mapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .enable(SerializationFeature.INDENT_OUTPUT);
    }

    static void write(ObjectMapper json, Map<String, Object> report, Path path) throws IOException {
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        json.writeValue(path.toFile(), report);
    }

    @SuppressWarnings("unchecked")
    static void printTable(Map<String, Object> report, PrintStream out) {
        Map<String, Object> config = (Map<String, Object>) report.get("config");
        out.printf("config=%s ask_mode=%s generator=%s citation_check=%s corpus_version=%s%n", config.get("name"),
                config.get("ask_mode"), config.get("generator"), config.get("citation_check"),
                report.get("corpus_version"));
        Map<String, Object> retrieval = (Map<String, Object>) report.get("retrieval");
        out.printf("%-8s %8s %8s %8s %9s %8s %8s %8s%n", "mode", "R@1", "R@3", "R@5", "R@10", "P@5", "MRR",
                "nDCG@10");
        for (RetrievalMode mode : RetrievalMode.values()) {
            Map<String, Object> m = (Map<String, Object>) retrieval.get(mode.wire());
            out.printf("%-8s %8.4f %8.4f %8.4f %9.4f %8.4f %8.4f %8.4f%n", mode.wire(), d(m.get("recall@1")),
                    d(m.get("recall@3")), d(m.get("recall@5")), d(m.get("recall@10")), d(m.get("precision@5")),
                    d(m.get("mrr")), d(m.get("ndcg@10")));
        }
        ((Map<String, Object>) report.get("answer")).forEach((k, v) -> out.printf("%-28s %8.4f%n", k, d(v)));
        Map<String, Object> latency = (Map<String, Object>) report.get("latency_ms");
        out.printf("%-28s %8.3f%n%-28s %8.3f%n", "latency_p50_ms", d(latency.get("p50")), "latency_p95_ms",
                d(latency.get("p95")));
    }

    private static double d(Object o) {
        return ((Number) o).doubleValue();
    }
}
