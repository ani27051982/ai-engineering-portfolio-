package dev.akdubey.ledger.store;

import java.util.function.Supplier;

/**
 * Runs work atomically: everything written inside one call commits together or not at all. Calls nest (an inner
 * call joins the outer transaction). The Postgres implementation is a Spring transaction; the in-memory one is a
 * process-wide lock with an undo log.
 *
 * @author Animesh Kumar Dubey
 */
public interface Transactor {

    <T> T inTransaction(Supplier<T> work);

    default void run(Runnable work) {
        inTransaction(() -> {
            work.run();
            return null;
        });
    }

    /** Runs {@code action} after the surrounding transaction commits, or now when there is none. */
    void afterCommit(Runnable action);
}
