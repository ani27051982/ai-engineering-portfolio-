package dev.frauddecisioning.review;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.ScoreResponse;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.store.DecisionStore;
import java.time.Clock;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory manual review queue, listed in the order {@link DecisionStore#reviews} promises.
 *
 * @author Animesh Kumar Dubey
 */
public class ReviewQueue {

    public static class NotFoundException extends RuntimeException {
        public NotFoundException(String id) {
            super("No review case " + id);
        }
    }

    public static class AlreadyResolvedException extends RuntimeException {
        public AlreadyResolvedException(String id) {
            super("Review case " + id + " is already resolved");
        }
    }

    private final ConcurrentMap<String, ReviewCase> cases = new ConcurrentHashMap<>();
    private final Clock clock;

    public ReviewQueue(Clock clock) {
        this.clock = clock;
    }

    public void enqueue(Transaction tx, ScoreResponse response) {
        cases.putIfAbsent(tx.transactionId(), new ReviewCase(tx.transactionId(), tx.accountId(), tx.amount(),
                tx.currency(), response.score(), response.reasons(), clock.instant(),
                ReviewCase.Status.PENDING, null, null, null, null));
    }

    public Optional<ReviewCase> find(String id) {
        return Optional.ofNullable(cases.get(id));
    }

    public List<ReviewCase> list(Optional<ReviewCase.Status> status) {
        Comparator<ReviewCase> byCreation = Comparator.comparing(ReviewCase::createdAt).thenComparing(ReviewCase::id);
        Comparator<ReviewCase> order = status.map(s -> switch (s) {
            case PENDING -> byCreation;
            case RESOLVED -> Comparator.comparing(ReviewCase::resolvedAt).thenComparing(ReviewCase::id).reversed();
        }).orElse(byCreation.reversed());
        return cases.values().stream()
                .filter(c -> status.isEmpty() || c.status() == status.get())
                .sorted(order)
                .limit(DecisionStore.LIST_LIMIT)
                .toList();
    }

    public ReviewCase resolve(String id, Decision outcome, String note, Reviewer by) {
        if (outcome == Decision.REVIEW) {
            throw new IllegalArgumentException("A review must resolve to APPROVE or DECLINE");
        }
        ReviewCase updated = cases.compute(id, (key, current) -> {
            if (current == null) {
                throw new NotFoundException(id);
            }
            if (current.status() == ReviewCase.Status.RESOLVED) {
                throw new AlreadyResolvedException(id);
            }
            return current.resolve(outcome, note, clock.instant(), by);
        });
        return updated;
    }

    public long pendingCount() {
        return cases.values().stream().filter(c -> c.status() == ReviewCase.Status.PENDING).count();
    }

    public void clear() {
        cases.clear();
    }
}
