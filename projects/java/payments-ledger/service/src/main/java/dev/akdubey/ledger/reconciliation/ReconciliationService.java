package dev.akdubey.ledger.reconciliation;

import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.idempotency.RequestHasher;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentService;
import dev.akdubey.ledger.payment.PaymentState;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.store.IdGenerator;
import dev.akdubey.ledger.store.LedgerStore;
import dev.akdubey.ledger.store.Transactor;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Reconciles a processor settlement file against the ledger.
 * <ul>
 *   <li>Each row is matched by {@code payment_id}, then by {@code processor_ref}. A row whose reference is not the
 *       one of its payment is not settled.</li>
 *   <li>Outcomes: {@code matched} (CAPTURED, same currency and amount: moved to SETTLED, DR bank:settlement /
 *       CR cash:clearing), {@code amount_mismatch}, {@code currency_mismatch}, {@code missing_in_ledger} (no such
 *       payment, one that has no capture to settle, or an id with a reference that is not its own),
 *       {@code duplicate_in_file} (a later row for a payment the file already named), {@code already_settled} (also
 *       when it was refunded since), and {@code missing_in_file} (CAPTURED payments the file does not mention).</li>
 *   <li>The whole run is one database transaction, and idempotent: the file's SHA-256 is stored with the report,
 *       so the same file again changes nothing and returns the stored report.</li>
 * </ul>
 * Payments are locked in id order before any row is applied, the same order every writer uses. The shared balance
 * rows of bank:settlement and cash:clearing are locked last, once everything else is written, because captures and
 * refunds of other payments wait for them.
 *
 * @author Animesh Kumar Dubey
 */
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private final LedgerStore store;
    private final PaymentService payments;
    private final Transactor tx;
    private final IdGenerator ids;
    private final Clock clock;
    private final ObjectMapper mapper;
    private final LedgerMetrics metrics;

    public ReconciliationService(LedgerStore store, PaymentService payments, Transactor tx, IdGenerator ids,
                                 Clock clock, ObjectMapper mapper, LedgerMetrics metrics) {
        this.store = store;
        this.payments = payments;
        this.tx = tx;
        this.ids = ids;
        this.clock = clock;
        this.mapper = mapper;
        this.metrics = metrics;
    }

    /** A report and whether it was produced by an earlier run of the same file. */
    public record Run(ReconciliationReport report, boolean rerun) {
    }

    public Run reconcile(byte[] file, String fileName, Actor by) {
        String sha = RequestHasher.hashBytes(file);
        Optional<ReconciliationReport> earlier = byHash(sha);
        if (earlier.isPresent()) {
            log.info("Settlement file {} ({}) was reconciled before as {}: returning the stored report", fileName,
                    sha.substring(0, 12), earlier.get().id());
            return new Run(earlier.get(), true);
        }
        List<SettlementRow> rows = SettlementFileParser.parse(file);
        Run run = tx.inTransaction(() -> {
            // Two uploads of one file at once: the second waits here, then finds the first one's report.
            store.lockSettlementFile(sha);
            return byHash(sha).map(r -> new Run(r, true)).orElseGet(() -> new Run(run(sha, fileName, rows, by), false));
        });
        ReconciliationReport report = run.report();
        if (!run.rerun()) {
            report.summary().forEach((outcome, n) -> metrics.reconciliationOutcome(outcome, n));
            log.info("Reconciliation {} of {} ({} rows) by {}: {}", report.id(), fileName, rows.size(), by.name(),
                    report.summary());
        }
        return run;
    }

    private ReconciliationReport run(String sha, String fileName, List<SettlementRow> rows, Actor by) {
        String id = ids.reconciliationId();
        Instant now = clock.instant();
        // Resolve rows to payments first, then lock those payments in id order (deadlock free).
        Map<Integer, Payment> resolved = resolve(rows);
        Map<String, Payment> locked = new HashMap<>();
        store.lockPayments(resolved.values().stream().map(Payment::id).distinct().sorted().toList())
                .forEach(p -> locked.put(p.id(), p));

        Map<String, Integer> summary = new LinkedHashMap<>();
        ReconciliationReport.OUTCOMES.forEach(o -> summary.put(o, 0));
        Map<String, Long> settled = new TreeMap<>();
        List<ReconciliationReport.Row> out = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        List<PaymentService.Settlement> matched = new ArrayList<>();
        for (SettlementRow row : rows) {
            Payment found = resolved.get(row.line());
            ReconciliationReport.Row r;
            if (found == null) {
                r = row(row, "missing_in_ledger", null, null, "no payment with this payment_id or processor_ref");
            } else if (carriesAnotherReference(row, found)) {
                // Not counted as seen: neither payment is identified, so a clean row can still settle it.
                r = row(row, "missing_in_ledger", null, null,
                        "processor_ref is not the one of this payment_id");
            } else if (!seen.add(found.id())) {
                r = row(row, "duplicate_in_file", found, null, "payment " + found.id() + " is already in this file");
            } else {
                Payment p = locked.get(found.id());
                if (!p.currency().name().equals(row.currency())) {
                    r = row(row, "currency_mismatch", p, null, "ledger currency " + p.currency() + ", file "
                            + row.currency());
                } else if (p.settledAmount() > 0) {
                    // Not the state: a refund after the settlement moves it on to (PARTIALLY_)REFUNDED.
                    r = row(row, "already_settled", p, null, "settled before, " + p.settledAmount() + " "
                            + p.currency());
                } else if (p.state() != PaymentState.CAPTURED) {
                    r = row(row, "missing_in_ledger", p, null, "payment is " + p.state()
                            + "; only CAPTURED payments can settle");
                } else if (p.capturedAmount() != row.amount()) {
                    r = row(row, "amount_mismatch", p, null, "ledger captured " + p.capturedAmount() + ", file "
                            + row.amount() + " (difference " + (row.amount() - p.capturedAmount()) + ")");
                } else {
                    matched.add(new PaymentService.Settlement(p, row.amount()));
                    settled.merge(p.currency().name(), row.amount(), Long::sum);
                    r = row(row, "matched", p, null, null);
                }
            }
            summary.merge(r.outcome(), 1, Integer::sum);
            out.add(r);
        }
        List<LedgerTransaction> journal = payments.settle(matched, id, by);
        Iterator<LedgerTransaction> settlements = journal.iterator();
        out.replaceAll(r -> r.outcome().equals("matched") ? r.withLedgerTransaction(settlements.next().id()) : r);
        for (Payment p : store.paymentsInState(PaymentState.CAPTURED)) {
            if (!seen.contains(p.id())) {
                out.add(new ReconciliationReport.Row(null, "missing_in_file", p.id(), p.processorRef(), null,
                        p.capturedAmount(), null, p.currency().name(), null, "captured but not in the settlement file"));
                summary.merge("missing_in_file", 1, Integer::sum);
            }
        }
        ReconciliationReport report = new ReconciliationReport(id, sha, fileName, rows.size(), now.toString(),
                summary, settled, out);
        store.insertReconciliation(new LedgerStore.ReconciliationRecord(id, sha, fileName, rows.size(),
                toJson(report), now, by.id(), by.name()));
        payments.applySettlements(journal);
        return report;
    }

    /** The payment of each row by line number: by {@code payment_id}, then by {@code processor_ref}. */
    private Map<Integer, Payment> resolve(List<SettlementRow> rows) {
        Map<String, Payment> byId = new HashMap<>();
        store.findPayments(rows.stream().map(SettlementRow::paymentId).filter(s -> !s.isEmpty()).distinct().toList())
                .forEach(p -> byId.put(p.id(), p));
        Map<String, Payment> byRef = new HashMap<>();
        store.findPaymentsByProcessorRef(rows.stream().filter(r -> !byId.containsKey(r.paymentId()))
                        .map(SettlementRow::processorRef).filter(s -> !s.isEmpty()).distinct().toList())
                .forEach(p -> byRef.put(p.processorRef(), p));
        Map<Integer, Payment> resolved = new HashMap<>();
        for (SettlementRow row : rows) {
            Payment p = byId.getOrDefault(row.paymentId(), byRef.get(row.processorRef()));
            if (p != null) {
                resolved.put(row.line(), p);
            }
        }
        return resolved;
    }

    /** True when the row was found by its id but its reference is another payment's, or nobody's. */
    private static boolean carriesAnotherReference(SettlementRow row, Payment found) {
        return !row.processorRef().isEmpty() && found.processorRef() != null
                && !row.processorRef().equals(found.processorRef());
    }

    private static ReconciliationReport.Row row(SettlementRow row, String outcome, Payment p, String ltx,
                                                String detail) {
        return new ReconciliationReport.Row(row.line(), outcome, p != null ? p.id() : emptyToNull(row.paymentId()),
                p != null && p.processorRef() != null ? p.processorRef() : emptyToNull(row.processorRef()),
                row.amount(), p == null ? null : p.capturedAmount(), row.currency(),
                p == null ? null : p.currency().name(), ltx, detail);
    }

    private static String emptyToNull(String s) {
        return s == null || s.isEmpty() ? null : s;
    }

    public ReconciliationReport report(String id) {
        return store.findReconciliation(id).map(r -> fromJson(r.reportJson()))
                .orElseThrow(() -> LedgerException.notFound("reconciliation", id));
    }

    public List<LedgerStore.ReconciliationRecord> recent(int limit) {
        return store.listReconciliations(limit);
    }

    private Optional<ReconciliationReport> byHash(String sha) {
        return store.findReconciliationByHash(sha).map(r -> fromJson(r.reportJson()));
    }

    private String toJson(ReconciliationReport report) {
        try {
            return mapper.writeValueAsString(report);
        } catch (JacksonException e) {
            throw new IllegalStateException(e);
        }
    }

    private ReconciliationReport fromJson(String json) {
        try {
            ReconciliationReport r = mapper.readValue(json, ReconciliationReport.class);
            // jsonb does not keep key order; restore the report order so a re-run returns the identical body.
            Map<String, Integer> summary = new LinkedHashMap<>();
            ReconciliationReport.OUTCOMES.forEach(o -> summary.put(o, r.summary().getOrDefault(o, 0)));
            return new ReconciliationReport(r.id(), r.fileSha256(), r.fileName(), r.rowsInFile(), r.createdAt(),
                    summary, new TreeMap<>(r.settledByCurrency()), r.rows());
        } catch (JacksonException e) {
            throw new IllegalStateException("stored reconciliation report is unreadable", e);
        }
    }
}
