package dev.frauddecisioning.idempotency;

/**
 * Fast first check of a transaction id before anything touches the database. The Postgres primary key on
 * {@code decisions.transaction_id} stays the guarantee; the guard only saves the lookup for ids that are new.
 *
 * @author Animesh Kumar Dubey
 */
public interface IdempotencyGuard {

    enum Claim {
        /** This caller claimed the id first: skip the database lookup and decide. */
        NEW,
        /** Someone claimed the id before: read the stored decision (or wait for one still in flight). */
        SEEN,
        /** No answer (no guard configured, or Redis unavailable): check the store. */
        UNKNOWN
    }

    Claim claim(String transactionId);

    /** Gives the id back after a failed decision so a retry is not mistaken for a duplicate. */
    void release(String transactionId);

    IdempotencyGuard NONE = new IdempotencyGuard() {
        @Override
        public Claim claim(String transactionId) {
            return Claim.UNKNOWN;
        }

        @Override
        public void release(String transactionId) {
        }
    };
}
