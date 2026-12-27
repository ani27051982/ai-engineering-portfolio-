package dev.akdubey.llmgateway.usage;

import java.sql.SQLException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

/**
 * Tells a database that is away for a while (restart, failover, no connection, deadlock) from an
 * event it will never accept. The first is waited for, the second is not. Trying again is safe
 * either way, because {@link UsageRecorder} is idempotent by request id.
 *
 * @author Animesh Kumar Dubey
 */
public final class DatabaseOutage {

    /** After a failover the old primary may still answer, but only reads. */
    private static final String READ_ONLY_TRANSACTION = "25006";
    /** Class 54, a program limit such as an oversized index row: Spring files it under resources, but it stays. */
    private static final String PROGRAM_LIMIT = "54";

    private DatabaseOutage() {
    }

    public static boolean is(Throwable error) {
        boolean outage = false;
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof SQLException sql && sql.getSQLState() != null) {
                if (sql.getSQLState().startsWith(PROGRAM_LIMIT)) {
                    return false;
                }
                outage |= READ_ONLY_TRANSACTION.equals(sql.getSQLState());
            }
            outage |= t instanceof TransientDataAccessException || t instanceof RecoverableDataAccessException
                    || t instanceof DataAccessResourceFailureException || t instanceof CannotCreateTransactionException
                    // The connection broke inside the transaction: the rollback fails and hides the first error.
                    || t instanceof TransactionSystemException;
        }
        return outage;
    }
}
