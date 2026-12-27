package dev.akdubey.ledger.reconciliation;

import java.util.List;
import java.util.Map;

/**
 * The result of reconciling one settlement file, stored with the run and returned unchanged by a re-run of the same
 * file and by GET /v1/reconciliations/{id}.
 *
 * @param summary            row count per outcome, every outcome present (zeros included), in a fixed order
 * @param settledByCurrency  minor units moved to bank:settlement by this run, per currency
 * @param rows               file rows in file order, then the captured payments the file did not mention
 * @author Animesh Kumar Dubey
 */
public record ReconciliationReport(String id, String fileSha256, String fileName, int rowsInFile, String createdAt,
                                   Map<String, Integer> summary, Map<String, Long> settledByCurrency,
                                   List<Row> rows) {

    /** Outcomes, in report order. */
    public static final List<String> OUTCOMES = List.of("matched", "amount_mismatch", "currency_mismatch",
            "missing_in_ledger", "missing_in_file", "duplicate_in_file", "already_settled");

    /**
     * One reconciled row. {@code line} is null for missing_in_file (the payment is not in the file).
     */
    public record Row(Integer line, String outcome, String paymentId, String processorRef, Long fileAmount,
                      Long ledgerAmount, String fileCurrency, String ledgerCurrency, String ledgerTransactionId,
                      String detail) {

        Row withLedgerTransaction(String id) {
            return new Row(line, outcome, paymentId, processorRef, fileAmount, ledgerAmount, fileCurrency,
                    ledgerCurrency, id, detail);
        }
    }
}
