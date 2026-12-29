package dev.akdubey.llmobs.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.LlmobsProperties;
import dev.akdubey.llmobs.config.StoreProfiles;
import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.sdk.Text;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoreOutage;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka wiring, active with the {@code kafka} profile: the three topics, the outbox relay (scheduled) and the
 * online-evals listener container with retries and a dead-letter topic. DLT records keep the key (trace id) and
 * carry the headers {@code error}, {@code attempts}, {@code original-topic}, {@code original-partition} and
 * {@code original-offset}, as the shared contract defines. A store that is down is waited out: the record is tried
 * again until it can be stored and never dead-lettered for it.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile(StoreProfiles.KAFKA)
public class KafkaConfiguration {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfiguration.class);
    private static final int MAX_ERROR = 1000;
    private static final int MAX_DEAD_LETTER_BYTES = 1_000_000;
    private static final Set<String> DEAD_LETTER_HEADERS =
            Set.of("error", "attempts", "original-topic", "original-partition", "original-offset");

    @Bean
    NewTopic spansTopic(LlmobsProperties p) {
        return TopicBuilder.name(p.kafka().spansTopic()).partitions(p.kafka().partitions())
                .replicas(p.kafka().replicationFactor()).build();
    }

    @Bean
    NewTopic alertsTopic(LlmobsProperties p) {
        return TopicBuilder.name(p.kafka().alertsTopic()).partitions(p.kafka().partitions())
                .replicas(p.kafka().replicationFactor()).build();
    }

    @Bean
    NewTopic deadLetterTopic(LlmobsProperties p) {
        return TopicBuilder.name(p.kafka().deadLetterTopic()).partitions(1)
                .replicas(p.kafka().replicationFactor()).build();
    }

    @Bean
    @SuppressWarnings("unchecked")
    OutboxRelay outboxRelay(Store store, KafkaTemplate<?, ?> template, LlmobsMetrics metrics, LlmobsProperties p) {
        return new OutboxRelay(store, (KafkaTemplate<String, String>) template, metrics, p.kafka().relayBatchSize(),
                p.kafka().alertsTopic());
    }

    @Bean
    RelaySchedule relaySchedule(OutboxRelay relay, Store store, LlmobsProperties p) {
        return new RelaySchedule(relay, store, p.kafka().relayEnabled(), p.kafka().outboxRetention());
    }

    /** Runs the relay until the outbox is drained, every relay interval, and deletes old settled messages every hour. */
    public static final class RelaySchedule {
        private final OutboxRelay relay;
        private final Store store;
        private final boolean enabled;
        private final Duration retention;

        RelaySchedule(OutboxRelay relay, Store store, boolean enabled, Duration retention) {
            this.relay = relay;
            this.store = store;
            this.enabled = enabled;
            this.retention = retention;
        }

        @Scheduled(fixedDelayString = "${llmobs.kafka.relay-interval:200ms}")
        public void run() {
            if (!enabled) {
                return;
            }
            while (relay.relayOnce() > 0) {
                // keep going while messages come back
            }
        }

        @Scheduled(initialDelayString = "PT1M", fixedDelayString = "PT1H")
        public void purge() {
            if (!enabled) {
                return;
            }
            try {
                int n = store.purgeOutbox(Instant.now().minus(retention));
                if (n > 0) {
                    log.info("outbox purged messages={} older_than={}", n, retention);
                }
            } catch (RuntimeException e) {
                log.warn("outbox purge failed error={}", e.toString());
            }
        }
    }

    @Bean
    OnlineEvalsConsumer onlineEvalsConsumer(ObjectMapper json, OnlineEvaluator evaluator) {
        return new OnlineEvalsConsumer(new SpanMessages(json), evaluator);
    }

    @Bean
    @SuppressWarnings("unchecked")
    DefaultErrorHandler onlineEvalsErrorHandler(KafkaTemplate<?, ?> template, LlmobsProperties p) {
        LlmobsProperties.Kafka k = p.kafka();
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                (KafkaTemplate<Object, Object>) template, (record, ex) -> new TopicPartition(k.deadLetterTopic(), -1)) {
            @Override
            protected ProducerRecord<Object, Object> createProducerRecord(ConsumerRecord<?, ?> record,
                    TopicPartition topicPartition, Headers headers, byte[] key, byte[] value) {
                // A record at the size limit has no room for the error headers; whole it could never be dead-lettered,
                // and its partition would wait for it for good.
                if (value == null && size(record.key()) + size(record.value()) + size(headers) > MAX_DEAD_LETTER_BYTES) {
                    for (Header h : headers.toArray()) {
                        if (!DEAD_LETTER_HEADERS.contains(h.key())) {
                            headers.remove(h.key());
                        }
                    }
                    headers.add("truncated", bytes("true"));
                    return new ProducerRecord<>(topicPartition.topic(), null, cut(record.key(), MAX_ERROR),
                            cut(record.value(), MAX_DEAD_LETTER_BYTES / 4), headers);
                }
                return super.createProducerRecord(record, topicPartition, headers, key, value);
            }
        };
        // The stack trace and the full message can be long; with them a large record would no longer fit the topic.
        recoverer.excludeHeader(DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_STACKTRACE,
                DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_MSG);
        recoverer.setHeadersFunction((record, ex) -> {
            Throwable cause = ex instanceof ListenerExecutionFailedException && ex.getCause() != null ? ex.getCause() : ex;
            RecordHeaders h = new RecordHeaders();
            h.add("error", bytes(Text.cut(String.valueOf(cause.getMessage()), MAX_ERROR)));
            h.add("attempts", bytes(Integer.toString(attempts(record))));
            h.add("original-topic", bytes(record.topic()));
            h.add("original-partition", bytes(Integer.toString(record.partition())));
            h.add("original-offset", bytes(Long.toString(record.offset())));
            log.warn("dead-lettered span message topic={} partition={} offset={} error={}", record.topic(),
                    record.partition(), record.offset(), cause.getMessage());
            return h;
        });
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer,
                new FixedBackOff(k.retryBackoff().toMillis(), Math.max(0, k.maxAttempts() - 1)));
        handler.addNotRetryableExceptions(PoisonMessageException.class);
        // Between two tries the container keeps polling, so the consumer stays in its group however long it takes.
        handler.setBackOffFunction((record, ex) -> StoreOutage.is(ex) ? outageBackOff() : null);
        handler.setCommitRecovered(true);
        return handler;
    }

    /** 0.5 s doubling to 10 s, without an end. */
    static ExponentialBackOff outageBackOff() {
        ExponentialBackOff b = new ExponentialBackOff(500, 2);
        b.setMaxInterval(10_000);
        return b;
    }

    /** How often this record was delivered before it was given up. */
    static int attempts(ConsumerRecord<?, ?> record) {
        Header h = record.headers().lastHeader(KafkaHeaders.DELIVERY_ATTEMPT);
        return h == null ? 1 : ByteBuffer.wrap(h.value()).getInt();
    }

    private static String cut(Object text, int max) {
        return text == null ? null : Text.cut(text.toString(), max);
    }

    private static int size(Object text) {
        return text == null ? 0 : bytes(text.toString()).length;
    }

    private static int size(Headers headers) {
        int n = 0;
        for (Header h : headers) {
            n += h.key().length() + (h.value() == null ? 0 : h.value().length);
        }
        return n;
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Bean
    @SuppressWarnings("unchecked")
    ConcurrentMessageListenerContainer<String, String> onlineEvalsContainer(ConsumerFactory<?, ?> consumerFactory,
            DefaultErrorHandler onlineEvalsErrorHandler, OnlineEvalsConsumer consumer, LlmobsProperties p) {
        ContainerProperties props = new ContainerProperties(p.kafka().spansTopic());
        props.setGroupId(p.kafka().consumerGroup());
        props.setDeliveryAttemptHeader(true);
        props.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        props.setMessageListener((AcknowledgingMessageListener<String, String>) consumer::onMessage);
        ConcurrentMessageListenerContainer<String, String> container = new ConcurrentMessageListenerContainer<>(
                (ConsumerFactory<String, String>) consumerFactory, props);
        container.setConcurrency(p.kafka().partitions());
        container.setCommonErrorHandler(onlineEvalsErrorHandler);
        container.setAutoStartup(p.kafka().consumerEnabled());
        log.info("online-evals consumer group={} topic={} enabled={}", p.kafka().consumerGroup(),
                p.kafka().spansTopic(), p.kafka().consumerEnabled());
        return container;
    }
}
