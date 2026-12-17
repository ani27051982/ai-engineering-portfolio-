package dev.frauddecisioning.config;

import dev.frauddecisioning.messaging.CaseNotifications;
import dev.frauddecisioning.messaging.InMemoryCaseNotifications;
import dev.frauddecisioning.messaging.InvalidMessageException;
import dev.frauddecisioning.messaging.KafkaOutboxPublisher;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.messaging.MessagingMetrics;
import dev.frauddecisioning.messaging.ResolutionConflictException;
import dev.frauddecisioning.messaging.ReviewNotifierListener;
import dev.frauddecisioning.messaging.ReviewResolutionListener;
import dev.frauddecisioning.outbox.Outbox;
import dev.frauddecisioning.outbox.OutboxRelay;
import dev.frauddecisioning.store.DecisionStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.converter.ConversionException;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Kafka ({@code kafka} profile, switched on by KAFKA_BOOTSTRAP_SERVERS):
 * <ul>
 *   <li>the outbox relay, publishing decision events to {@code fraud.decisions} with an idempotent producer;</li>
 *   <li>the {@code fraud-review-notifier} consumer group on {@code fraud.decisions};</li>
 *   <li>the review resolutions consumer on {@code fraud.review-resolutions};</li>
 *   <li>one error handler for both: retries with exponential backoff, then {@code <topic>.DLT}.</li>
 * </ul>
 * Producer, consumer and listener settings (acks=all, idempotence, manual immediate acks) are in
 * application-kafka.yml and applied by Spring Boot's auto-configuration.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("kafka")
public class KafkaConfig {

    public static final String DLT_SUFFIX = ".DLT";
    public static final String DLT_ERROR_CLASS_HEADER = "fraud-dlt-error-class";
    public static final String DLT_ERROR_HEADER = "fraud-dlt-error";

    @Bean
    KafkaAdmin.NewTopics fraudTopics(FraudProperties props) {
        FraudProperties.Kafka k = props.kafka();
        return new KafkaAdmin.NewTopics(
                topic(k.topics().decisions(), k), topic(k.topics().decisions() + DLT_SUFFIX, k),
                topic(k.topics().resolutions(), k), topic(k.topics().resolutions() + DLT_SUFFIX, k));
    }

    private static NewTopic topic(String name, FraudProperties.Kafka k) {
        return TopicBuilder.name(name).partitions(k.partitions()).replicas(k.replicationFactor()).build();
    }

    @Bean
    MessagingMetrics messagingMetrics(MeterRegistry meters) {
        return new MessagingMetrics(meters);
    }

    @Bean
    KafkaOutboxPublisher kafkaOutboxPublisher(KafkaTemplate<String, String> template, FraudProperties props) {
        return new KafkaOutboxPublisher(template, props.kafka().topics().decisions(), props.kafka().relay().ackTimeout());
    }

    @Bean
    @ConditionalOnProperty(name = "fraud.kafka.relay.enabled", havingValue = "true", matchIfMissing = true)
    OutboxRelay outboxRelay(Outbox outbox, KafkaOutboxPublisher publisher, FraudProperties props,
                            MeterRegistry meters) {
        FraudProperties.Relay r = props.kafka().relay();
        return new OutboxRelay(outbox, publisher, r.batchSize(), r.interval(), r.retention(), meters);
    }

    /**
     * Failed records are retried in place with exponential backoff; after the last retry, or at once for a message
     * that can never succeed, they are published to {@code <topic>.DLT} on the same partition. The recoverer copies
     * the original headers and adds the exception class, message and stack trace and the original topic,
     * partition, offset, timestamp and consumer group as {@code kafka_dlt-*} headers, plus the listener's exception
     * class and message as {@code fraud-dlt-error-class} and {@code fraud-dlt-error}. The recovered offset is then
     * committed, so a poison message is handled once and the partition moves on.
     */
    @Bean
    CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, FraudProperties props,
                                         MessagingMetrics metrics) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + DLT_SUFFIX, record.partition())) {
            @Override
            public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception exception) {
                super.accept(record, consumer, exception);
                metrics.deadLettered(record.topic());
            }
        };
        // Two readable headers next to Spring's kafka_dlt-* ones: what the listener itself threw, unwrapped from the
        // container's ListenerExecutionFailedException.
        recoverer.addHeadersFunction((record, ex) -> {
            Throwable root = ex;
            while (root instanceof ListenerExecutionFailedException && root.getCause() != null) {
                root = root.getCause();
            }
            RecordHeaders headers = new RecordHeaders();
            headers.add(DLT_ERROR_CLASS_HEADER, root.getClass().getName().getBytes(StandardCharsets.UTF_8));
            headers.add(DLT_ERROR_HEADER, String.valueOf(root.getMessage()).getBytes(StandardCharsets.UTF_8));
            return headers;
        });
        FraudProperties.Retry retry = props.kafka().retry();
        ExponentialBackOff backOff = new ExponentialBackOff(retry.initialInterval().toMillis(), retry.multiplier());
        backOff.setMaxInterval(retry.maxInterval().toMillis());
        backOff.setMaxAttempts(retry.maxRetries());
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(InvalidMessageException.class, ResolutionConflictException.class,
                ConversionException.class);
        handler.setCommitRecovered(true);
        return handler;
    }

    @Bean
    @Profile("!postgres")
    CaseNotifications inMemoryCaseNotifications() {
        return new InMemoryCaseNotifications();
    }

    @Bean
    ReviewNotifierListener reviewNotifierListener(MessageCodec codec, CaseNotifications notifications,
                                                  MessagingMetrics metrics, FraudProperties props) {
        return new ReviewNotifierListener(codec, notifications, metrics, props.kafka().notifier().groupId());
    }

    @Bean
    ReviewResolutionListener reviewResolutionListener(MessageCodec codec, DecisionStore store,
                                                      MessagingMetrics metrics) {
        return new ReviewResolutionListener(codec, store, metrics);
    }
}
