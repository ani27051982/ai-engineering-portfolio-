package dev.frauddecisioning.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Consumer group {@code fraud-review-notifier} on {@code fraud.decisions}: opens a case notification for every
 * REVIEW decision and closes it on REVIEW_RESOLVED. The offset is committed (manual, immediate ack) only after
 * the projection is written, so a crash in between redelivers the event, and the projection's dedupe on the
 * event id makes the second apply a no-op. Invalid messages throw {@link InvalidMessageException}, which the
 * error handler sends straight to {@code fraud.decisions.DLT}; other failures are retried with backoff first.
 *
 * @author Animesh Kumar Dubey
 */
public class ReviewNotifierListener {

    public static final String LISTENER = "review-notifier";
    private static final Logger log = LoggerFactory.getLogger(ReviewNotifierListener.class);

    private final MessageCodec codec;
    private final CaseNotifications notifications;
    private final MessagingMetrics metrics;
    private final String groupId;

    public ReviewNotifierListener(MessageCodec codec, CaseNotifications notifications, MessagingMetrics metrics,
                                  String groupId) {
        this.codec = codec;
        this.notifications = notifications;
        this.metrics = metrics;
        this.groupId = groupId;
    }

    @KafkaListener(id = "${fraud.kafka.notifier.group-id}", groupId = "${fraud.kafka.notifier.group-id}",
            clientIdPrefix = "fraud-notifier", topics = "${fraud.kafka.topics.decisions}",
            autoStartup = "${fraud.kafka.notifier.enabled:true}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        DecisionEventMessage event = codec.decodeDecisionEvent(record.value());
        CaseNotifications.Result result = notifications.apply(event, groupId);
        if (result == CaseNotifications.Result.APPLIED) {
            log.info("Case {} for transaction {} (account {}, partition {}, offset {})",
                    "DECISION".equals(event.eventType()) ? "opened" : "closed " + event.decision(),
                    event.transactionId(), event.accountId(), record.partition(), record.offset());
        }
        metrics.consumed(LISTENER, result.name().toLowerCase(java.util.Locale.ROOT));
        ack.acknowledge();
    }
}
