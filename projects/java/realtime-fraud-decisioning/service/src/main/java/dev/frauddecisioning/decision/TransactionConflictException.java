package dev.frauddecisioning.decision;

/**
 * The transaction id was already used for a transaction with other details (amount, account, device, ...), so
 * neither the stored decision nor a new one would be right for this request.
 *
 * @author Animesh Kumar Dubey
 */
public class TransactionConflictException extends RuntimeException {

    public TransactionConflictException(String transactionId) {
        super("transactionId " + transactionId + " was already used for a transaction with different details. "
                + "Send a retry with exactly the same body, and a new transaction with a new transactionId.");
    }
}
