package dev.akdubey.ledger.reconciliation;

/**
 * One row of a processor settlement file. {@code line} is the 1-based line number in the file (the header is
 * line 1). Amounts are integer minor units.
 *
 * @author Animesh Kumar Dubey
 */
public record SettlementRow(int line, String processorRef, String paymentId, long amount, String currency,
                            String status, String settledAt) {
}
