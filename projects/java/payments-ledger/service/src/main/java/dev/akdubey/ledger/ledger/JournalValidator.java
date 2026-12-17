package dev.akdubey.ledger.ledger;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * Checks a journal entry before anything is written: at least two lines, every amount positive, every account
 * known, and per currency the debits equal the credits. The database checks the same balance rule again at commit
 * (deferred constraint trigger), so a bug here cannot leave an unbalanced transaction behind.
 *
 * @author Animesh Kumar Dubey
 */
public final class JournalValidator {

    private JournalValidator() {
    }

    /**
     * @param accounts every account the lines refer to, by id
     * @throws LedgerException {@link ErrorCode#LEDGER_INVARIANT_VIOLATED} when the entry is not a valid journal
     */
    public static void validate(List<PostingLine> lines, Map<String, Account> accounts) {
        if (lines.size() < 2) {
            throw invariant("a ledger transaction needs at least 2 postings, got " + lines.size());
        }
        Map<CurrencyCode, long[]> totals = new EnumMap<>(CurrencyCode.class);
        for (PostingLine line : lines) {
            if (line.amount() <= 0) {
                throw invariant("posting amounts must be positive, got " + line.amount() + " on " + line.accountId());
            }
            Account account = accounts.get(line.accountId());
            if (account == null) {
                throw invariant("unknown account " + line.accountId());
            }
            long[] t = totals.computeIfAbsent(account.currency(), c -> new long[2]);
            int side = line.direction() == Direction.DEBIT ? 0 : 1;
            t[side] = Math.addExact(t[side], line.amount());
        }
        totals.forEach((currency, t) -> {
            if (t[0] != t[1]) {
                throw invariant("unbalanced in " + currency + ": debits " + t[0] + ", credits " + t[1]);
            }
        });
    }

    private static LedgerException invariant(String detail) {
        return new LedgerException(ErrorCode.LEDGER_INVARIANT_VIOLATED, detail);
    }
}
