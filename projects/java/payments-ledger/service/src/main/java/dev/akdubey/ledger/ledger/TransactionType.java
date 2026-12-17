package dev.akdubey.ledger.ledger;

/**
 * Why a ledger transaction was written.
 *
 * @author Animesh Kumar Dubey
 */
public enum TransactionType {
    AUTHORIZATION, VOID, CAPTURE, REFUND, SETTLEMENT, FAILURE, MANUAL, REVERSAL
}
