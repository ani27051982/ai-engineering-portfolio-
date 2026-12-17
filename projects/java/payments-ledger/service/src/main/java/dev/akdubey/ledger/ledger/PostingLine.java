package dev.akdubey.ledger.ledger;

/**
 * One line of a journal entry before it is written: account, side and a positive amount in minor units.
 *
 * @author Animesh Kumar Dubey
 */
public record PostingLine(String accountId, Direction direction, long amount) {

    public static PostingLine debit(String accountId, long amount) {
        return new PostingLine(accountId, Direction.DEBIT, amount);
    }

    public static PostingLine credit(String accountId, long amount) {
        return new PostingLine(accountId, Direction.CREDIT, amount);
    }
}
