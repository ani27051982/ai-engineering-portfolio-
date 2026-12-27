package dev.akdubey.llmgateway.usage.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageRecorder;
import dev.akdubey.llmgateway.usage.UsageSchema;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Consumer group {@code gateway-billing}: turns usage events into the Postgres audit trail, usage
 * ledger and per-tenant daily totals.
 *
 * <p>At-least-once delivery, effectively-once effect: the offset is acknowledged (committed at
 * once, ack mode MANUAL_IMMEDIATE) only after {@link UsageRecorder#record} has committed its
 * transaction. If the process dies in between, the record is delivered again and the recorder's
 * dedupe on request id makes the second delivery a no-op.
 *
 * <p>Failures: a {@link PoisonMessageException} goes straight to the dead-letter topic. A database
 * outage is retried with backoff until the database is back. Any other exception (a constraint
 * violation) is retried by the container's DefaultErrorHandler and dead-lettered when the retries
 * run out.
 *
 * @author Animesh Kumar Dubey
 */
public class UsageAggregationConsumer {

    private final UsageRecorder recorder;
    private final ObjectMapper json;
    private final UsageSchema schema;
    private final AtomicLong recorded = new AtomicLong();
    private final AtomicLong auditOnly = new AtomicLong();
    private final AtomicLong duplicates = new AtomicLong();
    private final AtomicLong poison = new AtomicLong();
    private final AtomicLong failedAttempts = new AtomicLong();

    public UsageAggregationConsumer(UsageRecorder recorder, ObjectMapper json, UsageSchema schema) {
        this.recorder = recorder;
        this.json = json;
        this.schema = schema;
    }

    @KafkaListener(id = "${gateway.kafka.billing-group}", groupId = "${gateway.kafka.billing-group}",
            topics = "${gateway.kafka.usage-topic}", containerFactory = "usageListenerContainerFactory",
            concurrency = "${gateway.kafka.consumer-concurrency}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        UsageEvent event;
        try {
            event = parse(record);
        } catch (PoisonMessageException e) {
            poison.incrementAndGet();
            throw e;
        }
        UsageRecorder.Outcome outcome;
        try {
            outcome = recorder.record(event);
        } catch (RuntimeException e) {
            failedAttempts.incrementAndGet();
            throw e;
        }
        switch (outcome) {
            case RECORDED -> recorded.incrementAndGet();
            case AUDIT_ONLY -> auditOnly.incrementAndGet();
            case DUPLICATE -> duplicates.incrementAndGet();
        }
        ack.acknowledge();
    }

    UsageEvent parse(ConsumerRecord<String, String> record) {
        Header version = record.headers().lastHeader(UsageHeaders.SCHEMA_VERSION);
        String v = version == null ? null : new String(version.value(), StandardCharsets.UTF_8);
        if (!Integer.toString(UsageEvent.SCHEMA_VERSION).equals(v)) {
            throw new PoisonMessageException("unsupported schema-version header: " + v);
        }
        if (record.value() == null) {
            throw new PoisonMessageException("record has no value");
        }
        JsonNode node;
        try {
            node = json.readTree(record.value());
        } catch (Exception e) {
            throw new PoisonMessageException("value is not JSON", e);
        }
        List<String> errors = schema.validate(node);
        if (!errors.isEmpty()) {
            throw new PoisonMessageException("schema violations: " + errors);
        }
        UsageEvent event;
        try {
            event = json.treeToValue(node, UsageEvent.class);
        } catch (Exception e) {
            throw new PoisonMessageException("value does not map to UsageEvent", e);
        }
        if (!event.tenantId().equals(record.key())) {
            throw new PoisonMessageException("record key '" + record.key() + "' is not the event's tenant id");
        }
        return event;
    }

    public Map<String, Object> stats() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("recorded", recorded.get());
        out.put("auditOnly", auditOnly.get());
        out.put("duplicates", duplicates.get());
        out.put("poison", poison.get());
        out.put("failedAttempts", failedAttempts.get());
        return out;
    }
}
