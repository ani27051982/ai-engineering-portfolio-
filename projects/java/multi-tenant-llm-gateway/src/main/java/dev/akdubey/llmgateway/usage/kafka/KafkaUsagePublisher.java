package dev.akdubey.llmgateway.usage.kafka;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageEventHandler;
import dev.akdubey.llmgateway.usage.UsageSchema;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Publishes usage events to {@code gateway.usage}, keyed by tenant id so that one tenant's events
 * stay in order on one partition (and one consumer thread updates that tenant's daily row).
 * Runs on the {@code AsyncUsageDispatcher} thread, never on a request thread.
 *
 * <p>The producer is idempotent with {@code acks=all} (application-kafka.yml): a retried send
 * whose acknowledgement was lost is not written twice, and order within a partition holds even
 * with 5 requests in flight. That covers producer retries only; a duplicate from anywhere else is
 * absorbed by the consumer's dedupe on request id.
 *
 * @author Animesh Kumar Dubey
 */
public class KafkaUsagePublisher implements UsageEventHandler {

    private static final Logger log = LoggerFactory.getLogger(KafkaUsagePublisher.class);

    private final KafkaTemplate<String, String> template;
    private final ObjectMapper json;
    private final UsageSchema schema;
    private final String topic;
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong acked = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();

    public KafkaUsagePublisher(KafkaTemplate<String, String> template, ObjectMapper json, UsageSchema schema,
                               String topic) {
        this.template = template;
        this.json = json.copy().enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN);
        this.schema = schema;
        this.topic = topic;
    }

    @Override
    public void handle(UsageEvent event) throws Exception {
        ProducerRecord<String, String> record = toRecord(event);
        if (record == null) {
            return;
        }
        sent.incrementAndGet();
        template.send(record).whenComplete((result, ex) -> {
            if (ex == null) {
                acked.incrementAndGet();
            } else if (failed.incrementAndGet() % 100 == 1) {
                log.warn("usage event {} not delivered to {} ({} failures): {}", event.requestId(), topic,
                        failed.get(), ex.toString());
            }
        });
    }

    /** The record exactly as it is sent, or null when the event fails its own schema. */
    public ProducerRecord<String, String> toRecord(UsageEvent event) throws Exception {
        JsonNode value = json.valueToTree(event);
        List<String> errors = schema.validate(value);
        if (!errors.isEmpty()) {
            rejected.incrementAndGet();
            log.error("usage event {} rejected on produce, schema violations: {}", event.requestId(), errors);
            return null;
        }
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, null, event.tenantId(), json.writeValueAsString(value));
        record.headers()
                .add(header(UsageHeaders.SCHEMA_VERSION, Integer.toString(UsageEvent.SCHEMA_VERSION)))
                .add(header(UsageHeaders.EVENT_TYPE, UsageHeaders.TYPE))
                .add(header(UsageHeaders.REQUEST_ID, event.requestId()))
                .add(header(UsageHeaders.CONTENT_TYPE, "application/json"));
        return record;
    }

    @Override
    public void flush() {
        template.flush();
    }

    @Override
    public String name() {
        return "kafka";
    }

    public Map<String, Object> stats() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", topic);
        out.put("sent", sent.get());
        out.put("acked", acked.get());
        out.put("failed", failed.get());
        out.put("rejectedOnProduce", rejected.get());
        return out;
    }

    private static RecordHeader header(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }
}
