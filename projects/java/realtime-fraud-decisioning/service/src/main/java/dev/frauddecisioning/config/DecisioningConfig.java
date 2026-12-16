package dev.frauddecisioning.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.frauddecisioning.decision.DecisionService;
import dev.frauddecisioning.events.DecisionEventSink;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.events.ReplayService;
import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.features.InMemoryFeatureStore;
import dev.frauddecisioning.model.FaultInjectingScorer;
import dev.frauddecisioning.model.FraudModel;
import dev.frauddecisioning.model.LogisticModelScorer;
import dev.frauddecisioning.model.ModelLoader;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ResourceLoader;

@Configuration(proxyBeanMethods = false)
public class DecisioningConfig {

    private static final Logger log = LoggerFactory.getLogger(DecisioningConfig.class);
    private static final double PARITY_TOLERANCE = 1e-9;

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    FraudModel fraudModel(ResourceLoader resourceLoader, ObjectMapper mapper, FraudProperties props) {
        FraudModel model = ModelLoader.load(resourceLoader, mapper, props.model().path());
        log.info("Loaded model {} with {} features from {}", model.modelVersion(), model.featureNames().size(),
                props.model().path());
        return model;
    }

    /** The only ModelScorer bean: the logistic scorer wrapped so faults can be injected for demos. */
    @Bean
    FaultInjectingScorer modelScorer(FraudModel model, FraudProperties props) {
        LogisticModelScorer logistic = new LogisticModelScorer(model);
        double worst = logistic.verifyParity(PARITY_TOLERANCE);
        log.info("Train/serve parity verified on {} samples, max abs error {}",
                model.paritySamples() == null ? 0 : model.paritySamples().size(), worst);
        return new FaultInjectingScorer(logistic, props.model().timeoutMs() * 4 + 100);
    }

    @Bean
    @Profile("!redis")
    FeatureStore inMemoryFeatureStore() {
        return new InMemoryFeatureStore();
    }

    @Bean
    RulesEngine rulesEngine(FraudProperties props, FraudModel model) {
        double review = props.thresholds().review() != null ? props.thresholds().review() : model.threshold();
        log.info("Decision bands: APPROVE < {} <= REVIEW < {} <= DECLINE", review, props.thresholds().decline());
        return new RulesEngine(props.rules(), review, props.thresholds().decline());
    }

    @Bean
    ReviewQueue reviewQueue(Clock clock) {
        return new ReviewQueue(clock);
    }

    @Bean
    EventLog eventLog(Clock clock, ObjectProvider<DecisionEventSink> sinks) {
        return new EventLog(clock, sinks.orderedStream().toList());
    }

    @Bean
    DecisionStats decisionStats() {
        return new DecisionStats(10_000);
    }

    @Bean(destroyMethod = "shutdownNow")
    ExecutorService scoringExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    @Bean
    DecisionService decisionService(FeatureStore featureStore, FaultInjectingScorer scorer, RulesEngine rules,
                                    ReviewQueue reviewQueue, EventLog eventLog, DecisionStats stats,
                                    ExecutorService scoringExecutor, FraudProperties props) {
        return new DecisionService(featureStore, scorer, rules, reviewQueue, eventLog, stats, scoringExecutor,
                Duration.ofMillis(props.model().timeoutMs()));
    }

    @Bean
    ReplayService replayService(EventLog eventLog, FeatureStore featureStore) {
        return new ReplayService(eventLog, featureStore);
    }
}
