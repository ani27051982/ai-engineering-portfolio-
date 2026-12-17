package dev.akdubey.ledger.ledger;

/**
 * Account types of the chart of accounts. The normal balance side follows the type: assets and expenses grow
 * with debits, liabilities, revenue and equity grow with credits.
 *
 * @author Animesh Kumar Dubey
 */
public enum AccountType {
    ASSET(Direction.DEBIT),
    LIABILITY(Direction.CREDIT),
    REVENUE(Direction.CREDIT),
    EXPENSE(Direction.DEBIT),
    EQUITY(Direction.CREDIT);

    private final Direction normalSide;

    AccountType(Direction normalSide) {
        this.normalSide = normalSide;
    }

    public Direction normalSide() {
        return normalSide;
    }

    /** Balance in the account's normal sign: positive when the account holds what its type says it holds. */
    public long balance(long debitTotal, long creditTotal) {
        return normalSide == Direction.DEBIT ? debitTotal - creditTotal : creditTotal - debitTotal;
    }
}
