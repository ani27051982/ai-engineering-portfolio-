package dev.akdubey.llmobs.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.alerts.AlertEngine;
import dev.akdubey.llmobs.alerts.AlertLock;
import dev.akdubey.llmobs.config.AlertRules;
import dev.akdubey.llmobs.config.EvaluatorSettings;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.config.StandInSpecs;
import dev.akdubey.llmobs.demo.DemoRunner;
import dev.akdubey.llmobs.demo.DemoScenario;
import dev.akdubey.llmobs.demo.DemoTraffic;
import dev.akdubey.llmobs.evals.CachedJudge;
import dev.akdubey.llmobs.evals.Evaluators;
import dev.akdubey.llmobs.evals.InMemoryJudgeCache;
import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.evals.StandInJudge;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.offline.DatasetItem;
import dev.akdubey.llmobs.offline.OfflineRunner;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.Store;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.util.List;

/**
 * The toolkit's parts wired by hand over an in-memory store, for the CLI and for tests that do not need Spring:
 * the same classes the service uses, with the stand-in judge.
 *
 * @author Animesh Kumar Dubey
 */
public record LocalToolkit(Store store, Collector collector, Evaluators evaluators, OnlineEvaluator online,
                           AlertEngine alerts, PriceTable prices, StandInSpec spec, LlmobsMetrics metrics) {

    public static LocalToolkit create(Clock clock) {
        return create(clock, new InMemoryStore());
    }

    public static LocalToolkit create(Clock clock, Store store) {
        ObjectMapper json = new ObjectMapper();
        LlmobsMetrics metrics = new LlmobsMetrics(new SimpleMeterRegistry());
        PriceTable prices = PriceTable.load();
        EvaluatorSettings settings = EvaluatorSettings.load();
        Evaluators evaluators = new Evaluators(settings,
                new CachedJudge(new StandInJudge(settings), new InMemoryJudgeCache()));
        OnlineEvaluator online = new OnlineEvaluator(evaluators, store, metrics, clock);
        Collector collector = new Collector(store, new SpanValidator(), prices, metrics, json, clock, null);
        AlertEngine alerts = new AlertEngine(AlertRules.load(), store, AlertLock.local(), metrics, json, null);
        return new LocalToolkit(store, collector, evaluators, online, alerts, prices, StandInSpecs.load(), metrics);
    }

    public OfflineRunner offlineRunner() {
        return new OfflineRunner(spec, evaluators, prices);
    }

    public DemoRunner demoRunner() {
        DemoScenario scenario = DemoScenario.load();
        List<DatasetItem> items = DatasetItem.load(DatasetItem.DEFAULT_DATASET);
        return new DemoRunner(scenario, new DemoTraffic(scenario, spec, items), collector, online, alerts);
    }
}
