package dev.akdubey.ledger.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The service's own Prometheus metrics (HTTP request metrics come from Spring's {@code http_server_requests}):
 * <ul>
 *   <li>{@code ledger_idempotent_replays_total} (tag {@code source}: postgres, redis, memory)</li>
 *   <li>{@code ledger_idempotency_conflicts_total} (tag {@code reason}: request_in_progress, idempotency_key_reused)</li>
 *   <li>{@code ledger_idempotency_takeovers_total}: stale IN_PROGRESS keys taken over after the lock timeout</li>
 *   <li>{@code ledger_transactions_total} (tag {@code type})</li>
 *   <li>{@code ledger_payment_transitions_total} (tag {@code to_state})</li>
 *   <li>{@code ledger_reconciliation_outcomes_total} (tag {@code outcome})</li>
 *   <li>{@code ledger_illegal_transitions_total}</li>
 * </ul>
 *
 * @author Animesh Kumar Dubey
 */
public class LedgerMetrics {

    private final MeterRegistry registry;
    private final Map<String, Counter> counters = new ConcurrentHashMap<>();

    public LedgerMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    private Counter counter(String name, String description, String tag, String value) {
        return counters.computeIfAbsent(name + "|" + tag + "|" + value,
                k -> Counter.builder(name).description(description).tag(tag, value).register(registry));
    }

    public void replay(String source) {
        counter("ledger.idempotent.replays", "Responses replayed for a repeated Idempotency-Key", "source", source)
                .increment();
    }

    public void idempotencyConflict(String reason) {
        counter("ledger.idempotency.conflicts", "Requests refused by the idempotency check", "reason", reason)
                .increment();
    }

    public void idempotencyTakeover() {
        counter("ledger.idempotency.takeovers", "Stale IN_PROGRESS keys taken over", "kind", "stale_lock").increment();
    }

    public void ledgerTransaction(String type) {
        counter("ledger.transactions", "Ledger transactions written", "type", type.toLowerCase(Locale.ROOT))
                .increment();
    }

    public void transition(String toState) {
        counter("ledger.payment.transitions", "Payment state transitions", "to_state",
                toState.toLowerCase(Locale.ROOT)).increment();
    }

    public void illegalTransition() {
        counter("ledger.illegal.transitions", "Refused payment state transitions", "kind", "illegal").increment();
    }

    /** One payment event seen by the statements consumer: applied, or ignored as a duplicate delivery. */
    public void statementEvent(String result) {
        counter("ledger.statements.events", "Payment events seen by the merchant-statements consumer", "result",
                result).increment();
    }

    public void reconciliationOutcome(String outcome, long count) {
        if (count > 0) {
            counter("ledger.reconciliation.outcomes", "Reconciliation rows by outcome", "outcome", outcome)
                    .increment(count);
        }
    }

    public double count(String name, String tag, String value) {
        Counter c = counters.get(name + "|" + tag + "|" + value);
        return c == null ? 0 : c.count();
    }

    public MeterRegistry registry() {
        return registry;
    }
}
