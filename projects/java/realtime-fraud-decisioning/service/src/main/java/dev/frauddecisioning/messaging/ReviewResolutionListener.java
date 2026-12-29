package dev.frauddecisioning.messaging;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.review.Reviewer;
import dev.frauddecisioning.store.DecisionStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Consumes analyst verdicts from {@code fraud.review-resolutions} and resolves the review case through the same
 * store call as POST /v1/reviews/{id}/resolve (case update and REVIEW_RESOLVED outbox event in one transaction).
 * A redelivered verdict with the same outcome is acknowledged as a duplicate; a verdict for an unknown case or
 * one that contradicts the recorded outcome is dead-lettered for a person to look at.
 *
 * @author Animesh Kumar Dubey
 */
public class ReviewResolutionListener {

    public static final String LISTENER = "review-resolutions";
    private static final Logger log = LoggerFactory.getLogger(ReviewResolutionListener.class);

    private final MessageCodec codec;
    private final DecisionStore store;
    private final MessagingMetrics metrics;

    public ReviewResolutionListener(MessageCodec codec, DecisionStore store, MessagingMetrics metrics) {
        this.codec = codec;
        this.store = store;
        this.metrics = metrics;
    }

    @KafkaListener(id = "${fraud.kafka.resolutions.group-id}", groupId = "${fraud.kafka.resolutions.group-id}",
            clientIdPrefix = "fraud-resolutions", topics = "${fraud.kafka.topics.resolutions}",
            autoStartup = "${fraud.kafka.resolutions.enabled:true}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        ReviewResolutionMessage message = codec.decodeResolution(record.value());
        Decision outcome = Decision.valueOf(message.outcome());
        String note = message.analyst() == null ? message.note()
                : "[" + message.analyst() + "] " + (message.note() == null ? "" : message.note());
        String result;
        try {
            store.resolveReview(message.transactionId(), outcome, note,
                    new Reviewer(record.topic(), message.analyst()));
            result = "applied";
            log.info("Review {} resolved to {} from {} (resolution {})", message.transactionId(), outcome,
                    record.topic(), message.resolutionId());
        } catch (ReviewQueue.AlreadyResolvedException e) {
            ReviewCase current = store.findReview(message.transactionId()).orElseThrow(() -> e);
            if (current.outcome() != outcome) {
                throw new ResolutionConflictException("Review " + message.transactionId() + " is already resolved to "
                        + current.outcome() + ", resolution " + message.resolutionId() + " says " + outcome);
            }
            result = "duplicate";
        } catch (ReviewQueue.NotFoundException e) {
            throw new InvalidMessageException("No review case " + message.transactionId(), e);
        }
        metrics.consumed(LISTENER, result);
        ack.acknowledge();
    }
}
