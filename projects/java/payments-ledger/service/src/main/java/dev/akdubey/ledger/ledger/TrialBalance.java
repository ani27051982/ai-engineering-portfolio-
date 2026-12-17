package dev.akdubey.ledger.ledger;

import java.time.Instant;
import java.util.List;

/**
 * Per currency totals of every account's debits and credits. In a correct double-entry ledger each currency
 * balances; {@code balanced} is computed, never assumed.
 *
 * @author Animesh Kumar Dubey
 */
public record TrialBalance(boolean balanced, Instant generatedAt, List<CurrencyTotals> currencies) {

    /** Totals for one currency and the accounts behind them. */
    public record CurrencyTotals(CurrencyCode currency, long totalDebits, long totalCredits, boolean balanced,
                                 List<AccountLine> accounts) {
    }

    /** One account's totals and its balance in its normal sign. */
    public record AccountLine(String accountId, String code, AccountType type, long debitTotal, long creditTotal,
                              long balance) {
    }
}
