package dev.akdubey.ledger.api;

import dev.akdubey.ledger.ledger.LedgerService;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.outbox.Outbox;
import dev.akdubey.ledger.payment.PaymentService;
import dev.akdubey.ledger.payment.PaymentState;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.core.env.Environment;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * A small overview for the web UI: payments per state, journal size, outbox backlog, idempotency counters and
 * which backing services are on.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class StatsController {

    /** GET /v1/stats response. */
    public record StatsView(Map<String, Long> paymentsByState, long ledgerTransactions, long outboxPending,
                            boolean trialBalanceBalanced, double idempotentReplays, double idempotencyConflicts,
                            Map<String, Boolean> backends) {
    }

    private final PaymentService payments;
    private final LedgerService ledger;
    private final Outbox outbox;
    private final LedgerMetrics metrics;
    private final Environment env;

    public StatsController(PaymentService payments, LedgerService ledger, Outbox outbox, LedgerMetrics metrics,
                           Environment env) {
        this.payments = payments;
        this.ledger = ledger;
        this.outbox = outbox;
        this.metrics = metrics;
        this.env = env;
    }

    @GetMapping(path = "/v1/stats", produces = MediaType.APPLICATION_JSON_VALUE)
    public StatsView stats() {
        Map<PaymentState, Long> counts = payments.countsByState();
        Map<String, Long> byState = new LinkedHashMap<>();
        for (PaymentState s : PaymentState.values()) {
            byState.put(s.name(), counts.getOrDefault(s, 0L));
        }
        Map<String, Boolean> backends = new LinkedHashMap<>();
        for (String p : new String[] {"postgres", "redis", "kafka"}) {
            backends.put(p, env.matchesProfiles(p));
        }
        double replays = 0;
        for (String source : new String[] {"memory", "postgres", "redis"}) {
            replays += metrics.count("ledger.idempotent.replays", "source", source);
        }
        double conflicts = metrics.count("ledger.idempotency.conflicts", "reason", "request_in_progress")
                + metrics.count("ledger.idempotency.conflicts", "reason", "idempotency_key_reused");
        return new StatsView(byState, ledger.transactionCount(), outbox.pendingCount(),
                ledger.trialBalance().balanced(), replays, conflicts, backends);
    }
}
