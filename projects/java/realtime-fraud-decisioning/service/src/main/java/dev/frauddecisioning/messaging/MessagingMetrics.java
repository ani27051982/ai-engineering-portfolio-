package dev.frauddecisioning.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Counters for the two consumers, exported through Micrometer as {@code fraud.kafka.consumed} (tags: listener,
 * result) and {@code fraud.kafka.dead.lettered} (tag: topic). Kafka's own client metrics, including consumer lag
 * ({@code kafka.consumer.fetch.manager.records.lag.max}), are bound by Spring Boot next to them.
 *
 * @author Animesh Kumar Dubey
 */
public class MessagingMetrics {

    private final MeterRegistry meters;
    private final Map<String, Counter> counters = new ConcurrentHashMap<>();

    public MessagingMetrics(MeterRegistry meters) {
        this.meters = meters;
    }

    public void consumed(String listener, String result) {
        counters.computeIfAbsent("consumed|" + listener + "|" + result, k -> Counter.builder("fraud.kafka.consumed")
                .tag("listener", listener).tag("result", result).register(meters)).increment();
    }

    public void deadLettered(String topic) {
        counters.computeIfAbsent("dlt|" + topic, k -> Counter.builder("fraud.kafka.dead.lettered")
                .tag("topic", topic).register(meters)).increment();
    }

    /** Current counts, for GET /v1/admin/messaging. */
    public Map<String, Long> snapshot() {
        Map<String, Long> out = new LinkedHashMap<>();
        counters.keySet().stream().sorted().forEach(k -> out.put(k, (long) counters.get(k).count()));
        return out;
    }
}
