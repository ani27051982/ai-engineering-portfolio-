package dev.akdubey.regrag.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.config.RegragProperties;
import dev.akdubey.regrag.eval.EvalRunner;
import dev.akdubey.regrag.eval.GoldenItem;
import dev.akdubey.regrag.http.HttpTransport;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.pipeline.EngineSettings;
import dev.akdubey.regrag.pipeline.Generators;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import dev.akdubey.regrag.retrieval.InMemoryChunkIndex;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Service;

/**
 * {@code POST /v1/eval/run}: runs the golden set on a fresh in-memory engine over the corpus currently loaded, with
 * the stand-in generators, so an eval from the UI never calls a paid model and never touches the audit trail or the
 * caches. It measures the named configuration of {@link EngineSettings}, as the CI gate does, not changes made under
 * {@code regrag.pipeline}. The last report is kept for {@code GET /v1/eval/last}.
 *
 * @author Animesh Kumar Dubey
 */
@Service
public class EvalService {

    private final RagEngine live;
    private final RegragProperties props;
    private final ObjectMapper json;
    private final HttpTransport transport;
    private final Clock clock;
    private final AtomicReference<Map<String, Object>> last = new AtomicReference<>();
    /**
     * One run at a time, on a thread of its own: requests run on virtual threads, and a computation of seconds would
     * keep the carrier (there is one per CPU) from every other request, the liveness probe included.
     */
    private final ExecutorService worker = Executors.newSingleThreadExecutor(
            Thread.ofPlatform().daemon().name("eval").factory());

    public EvalService(RagEngine live, RegragProperties props, ObjectMapper json, HttpTransport transport,
            Clock clock) {
        this.live = live;
        this.props = props;
        this.json = json;
        this.transport = transport;
        this.clock = clock;
    }

    public Map<String, Object> run(String config, int k) {
        try {
            return worker.submit(() -> evaluate(config, k)).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while the evaluation ran", e);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
        }
    }

    private Map<String, Object> evaluate(String config, int k) {
        EngineSettings settings = EngineSettings.named(config);
        String generator = settings.generator().equals("auto") ? "extractive" : settings.generator();
        RagEngine engine = new RagEngine(settings, new HashingEmbedder(384), new InMemoryChunkIndex(),
                Generators.create(generator, name -> null, transport), EmbeddingCache.NONE, clock);
        engine.load(live.corpus().documents());
        List<GoldenItem> items = GoldenItem.load(Path.of(props.goldenPath()), json);
        Map<String, Object> report = EvalRunner.run(engine, items, k, config == null ? "default" : config);
        last.set(report);
        return report;
    }

    public Map<String, Object> last() {
        return last.get();
    }
}
