package dev.akdubey.regrag.events;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.store.StatsStore;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Consumes {@code <prefix>.answers.v1} and maintains the per-document answer statistics. The offset is committed
 * only after the statistics are written; the write is idempotent by event id, so a redelivery after a crash counts
 * once. Invalid records are poison (straight to the dead-letter topic); a failing write is retried with backoff by
 * the container's error handler, then dead-lettered; a database that is down is waited out.
 *
 * @author Animesh Kumar Dubey
 */
public class AnswerStatsConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnswerStatsConsumer.class);

    private final ObjectMapper json;
    private final AnswerEvents events;
    private final StatsStore stats;

    public AnswerStatsConsumer(ObjectMapper json, AnswerEvents events, StatsStore stats) {
        this.json = json;
        this.events = events;
        this.stats = stats;
    }

    @KafkaListener(id = "answer-stats", topics = "${regrag.kafka.answers-topic}",
            groupId = "${regrag.kafka.stats-group}", autoStartup = "${regrag.kafka.consumer-enabled:true}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        JsonNode event = parse(record.value());
        boolean applied = stats.apply(event.path("event_id").asText(), event);
        ack.acknowledge();
        log.info("answer event consumed: request_id={} partition={} offset={} applied={}", record.key(),
                record.partition(), record.offset(), applied);
    }

    JsonNode parse(String value) {
        JsonNode event;
        try {
            event = json.readTree(value);
        } catch (Exception e) {
            throw new PoisonMessageException("not JSON");
        }
        List<String> errors = events.validate(event);
        if (!errors.isEmpty()) {
            // Only the first ones: the text goes into the headers of the dead letter, which must stay small.
            throw new PoisonMessageException(errors.size() + " schema violations: " + errors.stream().limit(5)
                    .map(e -> e.length() > 200 ? e.substring(0, 200) + "..." : e).toList());
        }
        return event;
    }
}
