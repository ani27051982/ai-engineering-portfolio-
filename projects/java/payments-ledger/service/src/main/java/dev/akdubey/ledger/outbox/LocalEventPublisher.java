package dev.akdubey.ledger.outbox;

import dev.akdubey.ledger.events.EventCodec;
import dev.akdubey.ledger.statements.StatementProjection;
import java.util.List;

/**
 * Offline stand-in for Kafka: the outbox relay hands events straight to the statement projection, through the same
 * codec and the same idempotent apply as the Kafka consumer. Used when KAFKA_BOOTSTRAP_SERVERS is not set.
 *
 * @author Animesh Kumar Dubey
 */
public class LocalEventPublisher implements OutboxPublisher {

    private final EventCodec codec;
    private final StatementProjection projection;
    private final String groupId;

    public LocalEventPublisher(EventCodec codec, StatementProjection projection, String groupId) {
        this.codec = codec;
        this.projection = projection;
        this.groupId = groupId;
    }

    @Override
    public Result publish(List<OutboxMessage> batch) {
        for (OutboxMessage m : batch) {
            projection.apply(codec.decode(m.payload()), groupId);
        }
        return Result.all(batch);
    }
}
