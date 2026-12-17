package dev.akdubey.llmgateway.usage.kafka;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Lag of the billing consumer group per partition: log end offset minus committed offset,
 * read with the admin client. Returns an error entry instead of blocking when the broker is down.
 *
 * @author Animesh Kumar Dubey
 */
public class ConsumerLagReader implements DisposableBean {

    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    private final KafkaAdmin kafkaAdmin;
    private final String group;
    private final String topic;
    private volatile Admin admin;

    public ConsumerLagReader(KafkaAdmin kafkaAdmin, String group, String topic) {
        this.kafkaAdmin = kafkaAdmin;
        this.group = group;
        this.topic = topic;
    }

    public Map<String, Object> lag() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("group", group);
        out.put("topic", topic);
        try {
            Map<TopicPartition, OffsetAndMetadata> committed = admin().listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Map<TopicPartition, Long> ends = endOffsets();
            Map<Integer, Long> perPartition = new TreeMap<>();
            ends.forEach((tp, end) -> {
                OffsetAndMetadata c = committed.get(tp);
                perPartition.put(tp.partition(), end - (c == null ? 0 : c.offset()));
            });
            out.put("lagByPartition", perPartition);
            out.put("totalLag", perPartition.values().stream().mapToLong(Long::longValue).sum());
        } catch (Exception e) {
            out.put("error", e.getClass().getSimpleName() + ": " + e.getMessage());
        }
        return out;
    }

    private Map<TopicPartition, Long> endOffsets() throws Exception {
        var description = admin().describeTopics(java.util.List.of(topic)).allTopicNames()
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).get(topic);
        Map<TopicPartition, OffsetSpec> request = description.partitions().stream()
                .collect(Collectors.toMap(p -> new TopicPartition(topic, p.partition()), p -> OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> result =
                admin().listOffsets(request).all().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Map<TopicPartition, Long> ends = new LinkedHashMap<>();
        result.forEach((tp, info) -> ends.put(tp, info.offset()));
        return ends;
    }

    private Admin admin() {
        Admin a = admin;
        if (a == null) {
            synchronized (this) {
                if (admin == null) {
                    Map<String, Object> config = new LinkedHashMap<>(kafkaAdmin.getConfigurationProperties());
                    config.put("request.timeout.ms", (int) TIMEOUT.toMillis());
                    config.put("default.api.timeout.ms", (int) TIMEOUT.toMillis());
                    admin = Admin.create(config);
                }
                a = admin;
            }
        }
        return a;
    }

    @Override
    public void destroy() {
        Admin a = admin;
        if (a != null) {
            a.close(Duration.ofSeconds(2));
        }
    }
}
