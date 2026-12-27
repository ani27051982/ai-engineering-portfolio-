package dev.akdubey.ledger.statements;

import dev.akdubey.ledger.events.EventCodec;
import dev.akdubey.ledger.events.PaymentEventMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Consumer group {@code <prefix>.merchant-statements} on {@code <prefix>.payment-events.v1}. Builds the daily
 * merchant statements. The offset is committed (manual, immediate ack) only after the projection's transaction
 * commits, so a crash in between redelivers the event and the event-id dedupe makes the second apply a no-op.
 * Invalid messages go straight to the dead-letter topic; other failures are retried with backoff first, and for as
 * long as it takes while the database is unreachable (see KafkaConfig).
 *
 * @author Animesh Kumar Dubey
 */
public class StatementsListener {

    private static final Logger log = LoggerFactory.getLogger(StatementsListener.class);

    private final EventCodec codec;
    private final StatementProjection projection;
    private final String groupId;
    private final LedgerMetrics metrics;

    public StatementsListener(EventCodec codec, StatementProjection projection, String groupId,
                              LedgerMetrics metrics) {
        this.codec = codec;
        this.projection = projection;
        this.groupId = groupId;
        this.metrics = metrics;
    }

    @KafkaListener(id = "${ledger.kafka.topic-prefix}.merchant-statements",
            groupId = "${ledger.kafka.topic-prefix}.merchant-statements",
            clientIdPrefix = "ledger-statements", topics = "${ledger.kafka.topic-prefix}.payment-events.v1",
            autoStartup = "${ledger.kafka.statements-enabled:true}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        PaymentEventMessage event = codec.decode(record.value());
        StatementProjection.Result result = projection.apply(event, groupId);
        metrics.statementEvent(result == StatementProjection.Result.APPLIED ? "applied" : "duplicate");
        log.info("Statement {} for {} {} (merchant {}, partition {}, offset {})",
                result == StatementProjection.Result.APPLIED ? "updated" : "unchanged (duplicate)",
                event.eventType(), event.paymentId(), event.merchantId(), record.partition(), record.offset());
        ack.acknowledge();
    }
}
