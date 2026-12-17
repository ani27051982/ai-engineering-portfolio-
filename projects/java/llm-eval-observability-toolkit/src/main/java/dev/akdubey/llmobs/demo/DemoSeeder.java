package dev.akdubey.llmobs.demo;

import dev.akdubey.llmobs.alerts.AlertEngine;
import dev.akdubey.llmobs.config.LlmobsProperties;
import dev.akdubey.llmobs.evals.Evaluators;
import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.offline.DatasetItem;
import dev.akdubey.llmobs.offline.OfflineRunner;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import dev.akdubey.llmobs.store.Store;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * With {@code llmobs.seed-demo=true} (docker compose and the local k8s overlay), plays the demo day and the three
 * offline runs into an empty store at startup, so the UI has traces, metrics, alerts and run comparisons to show.
 * Runs on a background thread; a store that already holds spans is left alone.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class DemoSeeder {

    private static final Logger log = LoggerFactory.getLogger(DemoSeeder.class);

    private final LlmobsProperties props;
    private final Store store;
    private final Collector collector;
    private final OnlineEvaluator online;
    private final AlertEngine alerts;
    private final Evaluators evaluators;
    private final PriceTable prices;
    private final StandInSpec spec;

    public DemoSeeder(LlmobsProperties props, Store store, Collector collector, OnlineEvaluator online,
                      AlertEngine alerts, Evaluators evaluators, PriceTable prices, StandInSpec spec) {
        this.props = props;
        this.store = store;
        this.collector = collector;
        this.online = online;
        this.alerts = alerts;
        this.evaluators = evaluators;
        this.prices = prices;
        this.spec = spec;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        if (!props.seedDemo()) {
            return;
        }
        Thread.ofVirtual().name("demo-seeder").start(this::seed);
    }

    void seed() {
        try {
            if (store.spanCount() > 0) {
                log.info("demo seed skipped: the store already holds spans");
                return;
            }
            List<DatasetItem> items = DatasetItem.load(DatasetItem.DEFAULT_DATASET);
            DemoScenario scenario = DemoScenario.load();
            Map<String, Object> report = new DemoRunner(scenario, new DemoTraffic(scenario, spec, items), collector,
                    online, alerts).run();
            OfflineRunner runner = new OfflineRunner(spec, evaluators, prices);
            for (String variant : List.of("pro", "lite", "lite-v2")) {
                store.saveOfflineRun("offline-" + variant,
                        runner.run(DatasetItem.DEFAULT_DATASET, items, variant, Instant.now(), null));
            }
            log.info("demo seeded requests={} alerts={}", report.get("requests"), report.get("alerts"));
        } catch (RuntimeException e) {
            log.error("demo seed failed error={}", e.toString());
        }
    }
}
