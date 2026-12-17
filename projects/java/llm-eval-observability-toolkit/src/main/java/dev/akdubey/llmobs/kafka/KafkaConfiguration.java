package dev.akdubey.llmobs.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.LlmobsProperties;
import dev.akdubey.llmobs.config.StoreProfiles;
import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.store.Store;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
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
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka wiring, active with the {@code kafka} profile: the three topics, the outbox relay (scheduled) and the
 * online-evals listener container with retries and a dead-letter topic. DLT records keep the key (trace id) and
 * carry {@code error}, {@code attempts} and {@code original-topic} headers, as the shared contract defines.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile(StoreProfiles.KAFKA)
public class KafkaConfiguration {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfiguration.class);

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
    OutboxRelay outboxRelay(Store store, KafkaTemplate<?, ?> template, LlmobsProperties p) {
        return new OutboxRelay(store, (KafkaTemplate<String, String>) template, p.kafka().relayBatchSize());
    }

    @Bean
    RelaySchedule relaySchedule(OutboxRelay relay, LlmobsProperties p) {
        return new RelaySchedule(relay, p.kafka().relayEnabled());
    }

    /** Runs the relay until the outbox is drained, every relay interval. */
    public static final class RelaySchedule {
        private final OutboxRelay relay;
        private final boolean enabled;

        RelaySchedule(OutboxRelay relay, boolean enabled) {
            this.relay = relay;
            this.enabled = enabled;
        }

        @Scheduled(fixedDelayString = "${llmobs.kafka.relay-interval:200ms}")
        public void run() {
            if (!enabled) {
                return;
            }
            while (relay.relayOnce() > 0) {
                // keep going while full batches come back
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
                (KafkaTemplate<Object, Object>) template, (record, ex) -> new TopicPartition(k.deadLetterTopic(), -1));
        recoverer.setHeadersFunction((record, ex) -> {
            Throwable cause = ex instanceof ListenerExecutionFailedException && ex.getCause() != null ? ex.getCause() : ex;
            boolean poison = cause instanceof PoisonMessageException;
            RecordHeaders h = new RecordHeaders();
            h.add("error", String.valueOf(cause.getMessage()).getBytes(StandardCharsets.UTF_8));
            h.add("attempts", Integer.toString(poison ? 1 : k.maxAttempts()).getBytes(StandardCharsets.UTF_8));
            h.add("original-topic", record.topic().getBytes(StandardCharsets.UTF_8));
            log.warn("dead-lettered span message topic={} partition={} offset={} error={}", record.topic(),
                    record.partition(), record.offset(), cause.getMessage());
            return h;
        });
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer,
                new FixedBackOff(k.retryBackoff().toMillis(), Math.max(0, k.maxAttempts() - 1)));
        handler.addNotRetryableExceptions(PoisonMessageException.class);
        handler.setCommitRecovered(true);
        return handler;
    }

    @Bean
    @SuppressWarnings("unchecked")
    ConcurrentMessageListenerContainer<String, String> onlineEvalsContainer(ConsumerFactory<?, ?> consumerFactory,
            DefaultErrorHandler onlineEvalsErrorHandler, OnlineEvalsConsumer consumer, LlmobsProperties p) {
        ContainerProperties props = new ContainerProperties(p.kafka().spansTopic());
        props.setGroupId(p.kafka().consumerGroup());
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
