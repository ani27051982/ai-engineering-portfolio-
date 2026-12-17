package dev.akdubey.ledger.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.config.Json;
import dev.akdubey.ledger.events.EventCodec;
import dev.akdubey.ledger.idempotency.IdempotencyCache;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.IdempotencyStore;
import dev.akdubey.ledger.idempotency.InMemoryIdempotencyStore;
import dev.akdubey.ledger.ledger.LedgerService;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.outbox.OutboxMessage;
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
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The whole service wired without Spring: what the unit, regression and store-level integration tests drive.
 * In memory by default; the integration tests pass a Postgres backend. Seeded ids and a movable clock make every
 * run identical.
 *
 * @author Animesh Kumar Dubey
 */
public final class TestLedger {

    public static final Instant START = Instant.parse("2026-12-01T09:00:00Z");
    public static final String TOPIC = "ledger-test.payment-events.v1";

    /** The storage side of the service. */
    public record Backend(LedgerStore store, Transactor tx, IdempotencyStore idempotency,
                          StatementProjection statements, Supplier<List<OutboxMessage>> outbox) {
    }

    public final MutableClock clock;
    public final Transactor tx;
    public final LedgerStore store;
    public final IdGenerator ids;
    public final LedgerMetrics metrics = new LedgerMetrics(new SimpleMeterRegistry());
    public final ObjectMapper mapper = Json.newMapper();
    public final EventCodec codec = new EventCodec();
    public final LedgerService ledger;
    public final PaymentService payments;
    public final ReconciliationService reconciliation;
    public final IdempotencyStore idempotencyStore;
    public final IdempotencyService idempotency;
    public final StatementProjection statements;
    private final Supplier<List<OutboxMessage>> outbox;

    public TestLedger() {
        this(42L);
    }

    public TestLedger(long seed) {
        this(seed, TestLedger::inMemory);
    }

    public TestLedger(long seed, Function<MutableClock, Backend> backend) {
        clock = new MutableClock(START);
        Backend b = backend.apply(clock);
        store = b.store();
        tx = b.tx();
        idempotencyStore = b.idempotency();
        statements = b.statements();
        outbox = b.outbox();
        ids = IdGenerator.seeded(seed);
        ledger = new LedgerService(store, tx, ids, clock, metrics);
        payments = new PaymentService(store, ledger, tx, ids, clock, new SimulatedProcessor(5_000_000), codec, TOPIC,
                metrics);
        reconciliation = new ReconciliationService(store, payments, tx, ids, clock, mapper, metrics);
        idempotency = new IdempotencyService(idempotencyStore, IdempotencyCache.NONE, tx, clock, Duration.ofHours(24),
                Duration.ofSeconds(30), mapper, metrics);
    }

    public static Backend inMemory(MutableClock clock) {
        InMemoryTransactor tx = new InMemoryTransactor();
        InMemoryLedgerStore store = new InMemoryLedgerStore(tx, clock);
        return new Backend(store, tx, new InMemoryIdempotencyStore(tx), new InMemoryStatementProjection(),
                store::outboxMessages);
    }

    /** Every outbox message written so far, oldest first. */
    public List<OutboxMessage> outbox() {
        return outbox.get();
    }

    public PaymentService.CreatePayment payment(String merchant, long amount, String currency, String customer,
                                                boolean capture) {
        return new PaymentService.CreatePayment(merchant, amount, currency, customer, null, capture);
    }
}
