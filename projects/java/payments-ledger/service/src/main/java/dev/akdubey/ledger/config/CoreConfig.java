package dev.akdubey.ledger.config;

import dev.akdubey.ledger.events.EventCodec;
import dev.akdubey.ledger.idempotency.IdempotencyCache;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.IdempotencyStore;
import dev.akdubey.ledger.idempotency.InMemoryIdempotencyStore;
import dev.akdubey.ledger.ledger.LedgerService;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.outbox.LocalEventPublisher;
import dev.akdubey.ledger.outbox.OutboxRelay;
import dev.akdubey.ledger.payment.PaymentProcessor;
import dev.akdubey.ledger.payment.PaymentService;
import dev.akdubey.ledger.payment.SimulatedProcessor;
import dev.akdubey.ledger.reconciliation.ReconciliationService;
import dev.akdubey.ledger.statements.InMemoryStatementProjection;
import dev.akdubey.ledger.statements.StatementProjection;
import dev.akdubey.ledger.store.IdGenerator;
import dev.akdubey.ledger.store.InMemoryLedgerStore;
import dev.akdubey.ledger.store.InMemoryTransactor;
import dev.akdubey.ledger.store.LedgerStore;
import dev.akdubey.ledger.store.Transactor;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Wiring shared by every mode, plus the offline defaults: in-memory store, idempotency keys and statements, and an
 * outbox relay that feeds the statements directly instead of Kafka. The postgres, redis and kafka profiles
 * (switched on by DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS) replace those defaults.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
public class CoreConfig {

    private static final Logger log = LoggerFactory.getLogger(CoreConfig.class);

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    /** The type JsonMapper makes Spring MVC use this one instead of its own. */
    @Bean
    JsonMapper jsonMapper() {
        return Json.newMapper();
    }

    @Bean
    IdGenerator idGenerator(LedgerProperties props, Environment env) {
        if (props.ids().seed() != null && env.acceptsProfiles(Profiles.of("postgres"))) {
            // The sequence starts over with every process, so a second start would create ids that are stored already.
            log.warn("Ignoring ledger.ids.seed: seeded ids repeat after a restart and Postgres keeps the first ones");
            return IdGenerator.random();
        }
        if (props.ids().seed() != null) {
            log.warn("Seeded id generator (seed {}): reproducible ids for demos and tests only", props.ids().seed());
            return IdGenerator.seeded(props.ids().seed());
        }
        return IdGenerator.random();
    }

    @Bean
    LedgerMetrics ledgerMetrics(MeterRegistry registry) {
        return new LedgerMetrics(registry);
    }

    @Bean
    EventCodec eventCodec() {
        return new EventCodec();
    }

    /** Deterministic stand-in for a card processor (labelled as such in logs and README). */
    @Bean
    PaymentProcessor paymentProcessor(LedgerProperties props) {
        log.info("Payment processor: simulated stand-in (declines customer refs containing 'decline' and amounts"
                + " over {})", props.processor().maxAmount());
        return new SimulatedProcessor(props.processor().maxAmount());
    }

    // --- offline defaults ---

    @Bean
    @Profile("!postgres")
    InMemoryTransactor inMemoryTransactor() {
        return new InMemoryTransactor();
    }

    @Bean
    @Profile("!postgres")
    InMemoryLedgerStore inMemoryLedgerStore(InMemoryTransactor tx, Clock clock) {
        log.info("Ledger, payments and outbox are kept in memory (set DATABASE_URL for Postgres)");
        return new InMemoryLedgerStore(tx, clock);
    }

    @Bean
    @Profile("!postgres")
    InMemoryIdempotencyStore inMemoryIdempotencyStore(InMemoryTransactor tx) {
        return new InMemoryIdempotencyStore(tx);
    }

    @Bean
    @Profile("!postgres")
    InMemoryStatementProjection inMemoryStatementProjection() {
        return new InMemoryStatementProjection();
    }

    @Bean
    @Profile("!kafka")
    @ConditionalOnProperty(name = "ledger.relay.enabled", havingValue = "true", matchIfMissing = true)
    OutboxRelay localOutboxRelay(LedgerStore store, EventCodec codec, StatementProjection projection,
                                 LedgerProperties props, MeterRegistry meters) {
        log.info("Outbox relay publishes to the in-process statements projection (set KAFKA_BOOTSTRAP_SERVERS for"
                + " Kafka)");
        LedgerProperties.Relay r = props.relay();
        return new OutboxRelay(store, new LocalEventPublisher(codec, projection, props.kafka().statementsGroup()),
                r.batchSize(), r.interval(), r.retention(), meters);
    }

    // --- services ---

    @Bean
    LedgerService ledgerService(LedgerStore store, Transactor tx, IdGenerator ids, Clock clock,
                                LedgerMetrics metrics, MeterRegistry meters) {
        LedgerService service = new LedgerService(store, tx, ids, clock, metrics);
        Gauge.builder("ledger.transactions.stored", service, s -> safe(s::transactionCount))
                .description("Ledger transactions in the journal").register(meters);
        return service;
    }

    private static double safe(java.util.function.LongSupplier s) {
        try {
            return s.getAsLong();
        } catch (RuntimeException e) {
            return Double.NaN;
        }
    }

    @Bean
    PaymentService paymentService(LedgerStore store, LedgerService ledger, Transactor tx, IdGenerator ids,
                                  Clock clock, PaymentProcessor processor, EventCodec codec, LedgerProperties props,
                                  LedgerMetrics metrics) {
        return new PaymentService(store, ledger, tx, ids, clock, processor, codec,
                props.kafka().paymentEventsTopic(), metrics);
    }

    @Bean
    ReconciliationService reconciliationService(LedgerStore store, PaymentService payments, Transactor tx,
                                                IdGenerator ids, Clock clock, ObjectMapper mapper,
                                                LedgerMetrics metrics) {
        return new ReconciliationService(store, payments, tx, ids, clock, mapper, metrics);
    }

    @Bean
    IdempotencyService idempotencyService(IdempotencyStore store, ObjectProvider<IdempotencyCache> cache,
                                          Transactor tx, Clock clock, LedgerProperties props, ObjectMapper mapper,
                                          LedgerMetrics metrics) {
        return new IdempotencyService(store, cache.getIfAvailable(() -> IdempotencyCache.NONE), tx, clock,
                props.idempotency().ttl(), props.idempotency().lockTimeout(), mapper, metrics);
    }
}
