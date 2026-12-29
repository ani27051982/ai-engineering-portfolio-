package dev.akdubey.llmobs.store;

import java.sql.SQLException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

/**
 * Tells a store that is down for a while (wait and try again) from data that the store refuses (trying again cannot
 * help). Taking the first for the second loses good spans; the other way round blocks a partition for good.
 *
 * @author Animesh Kumar Dubey
 */
public final class StoreOutage {

    private StoreOutage() {
    }

    public static boolean is(Throwable error) {
        boolean outage = false;
        int depth = 0;
        for (Throwable t = error; t != null && depth < 20; t = t.getCause(), depth++) {
            if (t instanceof SQLException sql && sql.getSQLState() != null) {
                // The most exact answer there is; Spring also calls 54 (a row too large for an index) a resource failure.
                return outageState(sql.getSQLState());
            }
            // A commit or rollback that fails: the connection was lost inside the transaction.
            outage |= t instanceof DataAccessResourceFailureException || t instanceof CannotCreateTransactionException
                    || t instanceof TransactionSystemException
                    || t instanceof TransientDataAccessException || t instanceof RecoverableDataAccessException;
        }
        return outage;
    }

    /** Connection lost (08), rolled back (40), out of resources (53), shutting down (57), I/O error (58), read only. */
    private static boolean outageState(String state) {
        return state.startsWith("08") || state.startsWith("40") || state.startsWith("53") || state.startsWith("57")
                || state.startsWith("58") || state.equals("25006");
    }
}
