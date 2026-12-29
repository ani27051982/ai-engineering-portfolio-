package dev.frauddecisioning.store;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.ScoreResponse;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.outbox.Outbox;
import dev.frauddecisioning.outbox.OutboxMessage;
import dev.frauddecisioning.outbox.OutboxPublisher;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.Reviewer;
import dev.frauddecisioning.review.ReviewQueue;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Default store: the in-memory event log and review queue, exactly as before Postgres was added. With the
 * {@code kafka} profile and no database, the event log is also the outbox: a cursor marks how far the relay has
 * published. Nothing survives a restart.
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryDecisionStore implements DecisionStore, Outbox {

    private final EventLog eventLog;
    private final ReviewQueue reviewQueue;
    private final MessageCodec codec;
    private final Object relayLock = new Object();
    private int relayCursor;

    public InMemoryDecisionStore(EventLog eventLog, ReviewQueue reviewQueue, MessageCodec codec) {
        this.eventLog = eventLog;
        this.reviewQueue = reviewQueue;
        this.codec = codec;
    }

    @Override
    public boolean durable() {
        return false;
    }

    @Override
    public Optional<ScoreResponse> findDecision(Transaction tx) {
        return Optional.empty();
    }

    @Override
    public Optional<ScoreResponse> recordDecision(Transaction tx, ScoreResponse response) {
        eventLog.appendDecision(tx, response.decision(), response.score(), response.reasons(),
                response.fallbackUsed(), response.modelVersion());
        if (response.decision() == Decision.REVIEW) {
            reviewQueue.enqueue(tx, response);
        }
        return Optional.empty();
    }

    @Override
    public ReviewCase resolveReview(String transactionId, Decision outcome, String note, Reviewer by) {
        ReviewCase resolved = reviewQueue.resolve(transactionId, outcome, note, by);
        eventLog.appendReviewResolved(transactionId, resolved.accountId(), outcome);
        return resolved;
    }

    @Override
    public Optional<ReviewCase> findReview(String transactionId) {
        return reviewQueue.find(transactionId);
    }

    @Override
    public List<ReviewCase> reviews(Optional<ReviewCase.Status> status) {
        return reviewQueue.list(status);
    }

    @Override
    public long pendingReviews() {
        return reviewQueue.pendingCount();
    }

    @Override
    public List<DecisionEvent> recentEvents(int limit) {
        return eventLog.tail(limit);
    }

    @Override
    public void forEachDecidedTransaction(Consumer<Transaction> consumer) {
        eventLog.forEach(event -> {
            if (event.type() == DecisionEvent.Type.DECISION && event.transaction() != null) {
                consumer.accept(event.transaction());
            }
        });
    }

    // --- Outbox: the event log from the relay cursor onwards ---

    @Override
    public int relayBatch(int limit, OutboxPublisher publisher) {
        if (codec == null) {
            throw new IllegalStateException("This in-memory store was built without a message codec");
        }
        synchronized (relayLock) {
            List<DecisionEvent> batch = eventLog.slice(relayCursor, limit);
            if (batch.isEmpty()) {
                return 0;
            }
            List<OutboxMessage> messages = new ArrayList<>(batch.size());
            for (DecisionEvent event : batch) {
                messages.add(OutboxMessage.of(event.sequence(), event, codec));
            }
            OutboxPublisher.Result result = publisher.publish(messages);
            relayCursor += result.publishedIds().size();
            return result.publishedIds().size();
        }
    }

    @Override
    public long pendingCount() {
        synchronized (relayLock) {
            return eventLog.size() - (long) relayCursor;
        }
    }

    @Override
    public int purgePublished(java.time.Duration olderThan) {
        return 0;
    }
}
