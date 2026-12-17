package dev.akdubey.ledger.store;

import java.util.Random;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Ids for payments ({@code pay_}), ledger transactions ({@code ltx_}) and reconciliations ({@code rec_}). Random by
 * default. With a seed (property {@code ledger.ids.seed}, meant for the demo profile and the regression tests
 * only) the sequence is reproducible, so the committed sample settlement file can name payment ids.
 *
 * @author Animesh Kumar Dubey
 */
public final class IdGenerator {

    private final Random seeded;
    private final ReentrantLock lock = new ReentrantLock();

    private IdGenerator(Random seeded) {
        this.seeded = seeded;
    }

    public static IdGenerator random() {
        return new IdGenerator(null);
    }

    public static IdGenerator seeded(long seed) {
        return new IdGenerator(new Random(seed));
    }

    public boolean isSeeded() {
        return seeded != null;
    }

    public String paymentId() {
        return "pay_" + hex24();
    }

    public String transactionId() {
        return "ltx_" + hex24();
    }

    public String reconciliationId() {
        return "rec_" + hex24();
    }

    private String hex24() {
        if (seeded == null) {
            return UUID.randomUUID().toString().replace("-", "").substring(0, 24);
        }
        lock.lock();
        try {
            return String.format("%016x%08x", seeded.nextLong(), seeded.nextInt());
        } finally {
            lock.unlock();
        }
    }
}
