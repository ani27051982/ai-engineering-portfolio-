package dev.akdubey.regrag.events;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Kafka without Postgres: send right after the in-memory audit, asynchronously, keyed by request id. A failed
 * send is logged; without a database there is no outbox to retry from.
 *
 * @author Animesh Kumar Dubey
 */
public final class KafkaDirectSink implements EventSink {

    private static final Logger log = LoggerFactory.getLogger(KafkaDirectSink.class);

    private final KafkaTemplate<String, String> kafka;
    private final String topic;

    public KafkaDirectSink(KafkaTemplate<String, String> kafka, String topic) {
        this.kafka = kafka;
        this.topic = topic;
    }

    @Override
    public void afterAudit(String requestId, ObjectNode event) {
        try {
            kafka.send(topic, requestId, event.toString()).whenComplete((r, e) -> {
                if (e != null) {
                    notPublished(requestId, e);
                }
            });
        } catch (RuntimeException e) {
            // With no broker at all the send fails before it returns; the answer must still go out.
            notPublished(requestId, e);
        }
    }

    private static void notPublished(String requestId, Throwable e) {
        log.warn("answer event not published: request_id={} error=\"{}\"", requestId, e.getMessage());
    }
}
