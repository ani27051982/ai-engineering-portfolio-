package dev.akdubey.ledger.store;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Transactions for the in-memory stores. One process-wide reentrant lock serializes writers (simple and correct
 * for a single process), and every mutation registers an undo action, so a failure anywhere in the unit of work
 * puts every map back as it was: the same all-or-nothing behaviour the Postgres store gets from a database
 * transaction.
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryTransactor implements Transactor {

    private static final Logger log = LoggerFactory.getLogger(InMemoryTransactor.class);

    private final ReentrantLock lock = new ReentrantLock();
    private final ThreadLocal<Frame> current = new ThreadLocal<>();

    private static final class Frame {
        final Deque<Runnable> undo = new ArrayDeque<>();
        final List<Runnable> afterCommit = new ArrayList<>();
    }

    /** The lock the in-memory stores take for reads too, so a reader never sees half a unit of work. */
    public ReentrantLock lock() {
        return lock;
    }

    @Override
    public <T> T inTransaction(Supplier<T> work) {
        lock.lock();
        Frame frame = current.get();
        boolean outer = frame == null;
        if (outer) {
            frame = new Frame();
            current.set(frame);
        }
        try {
            T result = work.get();
            if (outer) {
                current.remove();
                lock.unlock();
                frame.afterCommit.forEach(InMemoryTransactor::runQuietly);
                return result;
            }
            lock.unlock();
            return result;
        } catch (RuntimeException | Error e) {
            if (outer) {
                // Roll back in reverse order of the writes.
                while (!frame.undo.isEmpty()) {
                    frame.undo.pop().run();
                }
                current.remove();
            }
            lock.unlock();
            throw e;
        }
    }

    /** Registers how to reverse a write made inside the current transaction. Outside one, the write just stands. */
    public void onRollback(Runnable undo) {
        Frame frame = current.get();
        if (frame != null) {
            frame.undo.push(undo);
        }
    }

    public boolean inTransaction() {
        return current.get() != null;
    }

    @Override
    public void afterCommit(Runnable action) {
        Frame frame = current.get();
        if (frame == null) {
            runQuietly(action);
        } else {
            frame.afterCommit.add(action);
        }
    }

    private static void runQuietly(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            log.warn("After-commit action failed: {}", e.toString());
        }
    }
}
