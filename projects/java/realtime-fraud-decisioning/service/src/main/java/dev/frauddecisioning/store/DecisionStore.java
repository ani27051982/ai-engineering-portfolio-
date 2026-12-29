package dev.frauddecisioning.store;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.ScoreResponse;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.Reviewer;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * System of record for decisions, the review queue and the decision event stream.
 *
 * <p>Two implementations: {@link InMemoryDecisionStore} (default, wraps the in-memory event log and review queue)
 * and {@link JdbcDecisionStore} (Postgres, {@code postgres} profile or DATABASE_URL), where a decision, its review
 * case and its outbox event are written in one database transaction.
 *
 * @author Animesh Kumar Dubey
 */
public interface DecisionStore {

    /** Longest list {@link #reviews} returns. */
    int LIST_LIMIT = 1_000;

    /** True when decisions survive a restart and are shared by replicas (Postgres). */
    boolean durable();

    /**
     * The stored decision for this transaction, if any. The in-memory store answers empty: there the decision
     * service's own in-process map is the idempotency store.
     *
     * @throws dev.frauddecisioning.decision.TransactionConflictException the id is stored with other details
     */
    Optional<ScoreResponse> findDecision(Transaction tx);

    /**
     * Records a decision, its DECISION event and, for REVIEW, a pending review case, atomically.
     *
     * @return empty when this call recorded the decision; the already stored response when another request
     *         (another replica, or a retry after a lost response) recorded the same transaction id first
     * @throws dev.frauddecisioning.decision.TransactionConflictException the id is stored with other details
     */
    Optional<ScoreResponse> recordDecision(Transaction tx, ScoreResponse response);

    /**
     * Resolves a pending review case, keeps who did it and records its REVIEW_RESOLVED event, atomically.
     *
     * @throws dev.frauddecisioning.review.ReviewQueue.NotFoundException        no such case
     * @throws dev.frauddecisioning.review.ReviewQueue.AlreadyResolvedException the case is already resolved
     */
    ReviewCase resolveReview(String transactionId, Decision outcome, String note, Reviewer by);

    Optional<ReviewCase> findReview(String transactionId);

    /**
     * At most {@link #LIST_LIMIT} cases: the pending queue oldest first, resolved cases with the last resolved first,
     * and without a status the newest cases first.
     */
    List<ReviewCase> reviews(Optional<ReviewCase.Status> status);

    long pendingReviews();

    /** The most recent events, oldest first. */
    List<DecisionEvent> recentEvents(int limit);

    /** Calls {@code consumer} with every decided transaction in the order the decisions were recorded. */
    void forEachDecidedTransaction(Consumer<Transaction> consumer);
}
