package dev.frauddecisioning.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.frauddecisioning.decision.DecisionService;
import dev.frauddecisioning.events.DecisionEventSink;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.events.ReplayService;
import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.features.InMemoryFeatureStore;
import dev.frauddecisioning.idempotency.IdempotencyGuard;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.model.FaultInjectingScorer;
import dev.frauddecisioning.model.FraudModel;
import dev.frauddecisioning.model.LogisticModelScorer;
import dev.frauddecisioning.model.ModelLoader;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import dev.frauddecisioning.store.DecisionStore;
import dev.frauddecisioning.store.InMemoryDecisionStore;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.hibernate.validator.HibernateValidatorConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.validation.ValidationConfigurationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ResourceLoader;

/**
 * Spring bean wiring for the clock, feature store, fault-injecting scorer,
 * codec, stores and executor.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
public class DecisioningConfig {

    private static final Logger log = LoggerFactory.getLogger(DecisioningConfig.class);
    private static final double PARITY_TOLERANCE = 1e-9;

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    /** {@code @PastOrPresent} asks the injected clock and allows the sender's clock to be a little ahead. */
    @Bean
    ValidationConfigurationCustomizer timestampValidation(Clock clock) {
        return configuration -> configuration.clockProvider(() -> clock)
                .addProperty(HibernateValidatorConfiguration.TEMPORAL_VALIDATION_TOLERANCE,
                        Long.toString(FeatureStore.MAX_CLOCK_SKEW.toMillis()));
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
    FeatureStore inMemoryFeatureStore(Clock clock) {
        return new InMemoryFeatureStore(clock);
    }

    @Bean
    RulesEngine rulesEngine(FraudProperties props, FraudModel model) {
        double review = props.thresholds().review() != null ? props.thresholds().review() : model.threshold();
        log.info("Decision bands: APPROVE < {} <= REVIEW < {} <= DECLINE", review, props.thresholds().decline());
        return new RulesEngine(props.rules(), review, props.thresholds().decline());
    }

    /** Validates and encodes Kafka messages against schemas/*.schema.json. */
    @Bean
    MessageCodec messageCodec() {
        return new MessageCodec();
    }

    /** Default system of record: the in-memory event log and review queue (replaced by Postgres in that profile). */
    @Bean
    @Profile("!postgres")
    InMemoryDecisionStore inMemoryDecisionStore(Clock clock, ObjectProvider<DecisionEventSink> sinks,
                                                MessageCodec codec) {
        log.info("Decisions, review queue and events are kept in memory (no DATABASE_URL / postgres profile)");
        return new InMemoryDecisionStore(new EventLog(clock, sinks.orderedStream().toList()), new ReviewQueue(clock),
                codec);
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
                                    DecisionStore store, ObjectProvider<IdempotencyGuard> guard, DecisionStats stats,
                                    ExecutorService scoringExecutor, FraudProperties props) {
        return new DecisionService(featureStore, scorer, rules, store, guard.getIfAvailable(() -> IdempotencyGuard.NONE),
                stats, scoringExecutor, Duration.ofMillis(props.model().timeoutMs()),
                props.idempotency().inFlightWait());
    }

    @Bean
    ReplayService replayService(DecisionStore store, FeatureStore featureStore) {
        return new ReplayService(store, featureStore);
    }
}
