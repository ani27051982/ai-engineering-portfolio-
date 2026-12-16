package dev.frauddecisioning.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Publishes decision events to Kafka, keyed by transaction id. Active with the {@code kafka} profile.
 * Sends are handed to one background thread (which keeps log order) so a slow or absent broker never
 * adds latency to a decision; a failed send is logged. The in-memory log stays the source of truth.
 */
public class KafkaDecisionEventSink implements DecisionEventSink, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaDecisionEventSink.class);

    private final KafkaTemplate<String, String> template;
    private final ObjectMapper mapper;
    private final String topic;
    private final ExecutorService publisher = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "kafka-decision-publisher");
        t.setDaemon(true);
        return t;
    });

    public KafkaDecisionEventSink(KafkaTemplate<String, String> template, ObjectMapper mapper, String topic) {
        this.template = template;
        this.mapper = mapper;
        this.topic = topic;
    }

    @Override
    public void publish(DecisionEvent event) {
        publisher.execute(() -> send(event));
    }

    private void send(DecisionEvent event) {
        try {
            String json = mapper.writeValueAsString(event);
            template.send(topic, event.transactionId(), json).whenComplete((result, error) -> {
                if (error != null) {
                    log.warn("Kafka publish failed for event {}: {}", event.sequence(), error.getMessage());
                }
            });
        } catch (JsonProcessingException | RuntimeException e) {
            log.warn("Kafka publish failed for event {}: {}", event.sequence(), e.getMessage());
        }
    }

    @Override
    public void close() {
        publisher.shutdown();
    }
}
