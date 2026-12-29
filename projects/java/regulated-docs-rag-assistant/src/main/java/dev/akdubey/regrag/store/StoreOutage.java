package dev.akdubey.regrag.store;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * Tells a database that cannot be used right now (down, restarting, failing over, too slow, no connection) from a
 * statement the database will never accept. The first is waited out; the second is the data's fault.
 *
 * @author Animesh Kumar Dubey
 */
public final class StoreOutage {

    private StoreOutage() {
    }

    public static boolean is(Throwable error) {
        SQLException sql = null;
        boolean unavailable = false;
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof CannotCreateTransactionException || t instanceof CannotGetJdbcConnectionException
                    || t instanceof SQLTransientConnectionException) {
                return true; // no connection, whatever the reason
            }
            if (t instanceof DataAccessResourceFailureException || t instanceof RecoverableDataAccessException
                    || t instanceof TransientDataAccessException) {
                unavailable = true;
            }
            if (t instanceof SQLException s && s.getSQLState() != null) {
                sql = s;
            }
        }
        // The database's own code decides: Spring also reports a value that is too long (class 54) as a resource failure.
        return sql == null ? unavailable : outageState(sql.getSQLState());
    }

    /** Connection, resources, operator (shutdown, cancelled by a time limit), system, deadlock, read-only standby. */
    private static boolean outageState(String state) {
        return state.startsWith("08") || state.startsWith("53") || state.startsWith("57") || state.startsWith("58")
                || state.startsWith("40") || state.equals("25006") || state.equals("55P03");
    }
}
