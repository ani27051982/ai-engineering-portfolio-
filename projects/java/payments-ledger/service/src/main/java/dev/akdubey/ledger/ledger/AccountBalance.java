package dev.akdubey.ledger.ledger;

/**
 * Cached running totals of one account. {@code version} grows by one with every write (optimistic check on top
 * of the row lock).
 *
 * @author Animesh Kumar Dubey
 */
public record AccountBalance(String accountId, long debitTotal, long creditTotal, long version) {

    public static AccountBalance empty(String accountId) {
        return new AccountBalance(accountId, 0, 0, 0);
    }

    public AccountBalance apply(Direction direction, long amount) {
        return direction == Direction.DEBIT
                ? new AccountBalance(accountId, Math.addExact(debitTotal, amount), creditTotal, version)
                : new AccountBalance(accountId, debitTotal, Math.addExact(creditTotal, amount), version);
    }

    public AccountBalance nextVersion() {
        return new AccountBalance(accountId, debitTotal, creditTotal, version + 1);
    }
}
