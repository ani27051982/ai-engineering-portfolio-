package dev.akdubey.ledger.config;

import dev.akdubey.ledger.events.EventCodec;
import dev.akdubey.ledger.events.InvalidMessageException;
import dev.akdubey.ledger.messaging.KafkaOutboxPublisher;
import dev.akdubey.ledger.outbox.Outbox;
import dev.akdubey.ledger.outbox.OutboxRelay;
import dev.akdubey.ledger.statements.StatementProjection;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.statements.StatementsListener;
import io.micrometer.core.instrument.Counter;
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
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.converter.ConversionException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka ({@code kafka} profile, switched on by KAFKA_BOOTSTRAP_SERVERS):
 * <ul>
 *   <li>topics {@code <prefix>.payment-events.v1} and {@code <prefix>.payment-events.v1.dlt}, keyed by payment id;</li>
 *   <li>the outbox relay with an idempotent producer (acks=all, enable.idempotence, application-kafka.yml);</li>
 *   <li>consumer group {@code <prefix>.merchant-statements}, which commits after its database write;</li>
 *   <li>its error handler: retries with exponential backoff, then the dead-letter topic; while the database is
 *       unreachable it waits instead.</li>
 * </ul>
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("kafka")
public class KafkaConfig {

    public static final String DLT_ERROR_CLASS_HEADER = "ledger-dlt-error-class";
    public static final String DLT_ERROR_HEADER = "ledger-dlt-error";

    @Bean
    KafkaAdmin.NewTopics ledgerTopics(LedgerProperties props) {
        LedgerProperties.Kafka k = props.kafka();
        return new KafkaAdmin.NewTopics(topic(k.paymentEventsTopic(), k), topic(k.deadLetterTopic(), k));
    }

    private static NewTopic topic(String name, LedgerProperties.Kafka k) {
        return TopicBuilder.name(name).partitions(k.partitions()).replicas(k.replicationFactor()).build();
    }

    @Bean
    KafkaOutboxPublisher kafkaOutboxPublisher(KafkaTemplate<String, String> template, LedgerProperties props) {
        return new KafkaOutboxPublisher(template, props.kafka().paymentEventsTopic(), props.relay().ackTimeout());
    }

    @Bean
    @ConditionalOnProperty(name = "ledger.relay.enabled", havingValue = "true", matchIfMissing = true)
    OutboxRelay kafkaOutboxRelay(Outbox outbox, KafkaOutboxPublisher publisher, LedgerProperties props,
                                 MeterRegistry meters) {
        LedgerProperties.Relay r = props.relay();
        return new OutboxRelay(outbox, publisher, r.batchSize(), r.interval(), r.retention(), meters);
    }

    /**
     * Failed records are retried in place with exponential backoff; after the last retry, or at once for a message
     * that breaks its schema, they go to {@code <prefix>.payment-events.v1.dlt} on the same partition with
     * Spring's {@code kafka_dlt-*} headers plus the listener's own exception class and message. The recovered
     * offset is then committed, so a poison message is handled once and the partition moves on. A database that
     * cannot be reached is not the record's fault: that record is retried until the database is back, and the
     * partition waits.
     */
    @Bean
    CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, LedgerProperties props,
                                         MeterRegistry meters) {
        Counter deadLettered = Counter.builder("ledger.kafka.dead.lettered")
                .description("Records sent to the dead-letter topic").register(meters);
        String dlt = props.kafka().deadLetterTopic();
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(dlt, record.partition())) {
            @Override
            public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception exception) {
                super.accept(record, consumer, exception);
                deadLettered.increment();
            }
        };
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
        LedgerProperties.Retry retry = props.kafka().retry();
        ExponentialBackOff backOff = new ExponentialBackOff(retry.initialInterval().toMillis(), retry.multiplier());
        backOff.setMaxInterval(retry.maxInterval().toMillis());
        backOff.setMaxAttempts(retry.maxRetries());
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        FixedBackOff untilTheDatabaseIsBack = new FixedBackOff(retry.maxInterval().toMillis(),
                FixedBackOff.UNLIMITED_ATTEMPTS);
        handler.setBackOffFunction((record, ex) -> isDatabaseUnreachable(ex) ? untilTheDatabaseIsBack : backOff);
        handler.addNotRetryableExceptions(InvalidMessageException.class, ConversionException.class);
        handler.setCommitRecovered(true);
        return handler;
    }

    static boolean isDatabaseUnreachable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof CannotCreateTransactionException || t instanceof CannotGetJdbcConnectionException
                    || t instanceof DataAccessResourceFailureException) {
                return true;
            }
        }
        return false;
    }

    @Bean
    StatementsListener statementsListener(EventCodec codec, StatementProjection projection, LedgerProperties props,
                                          LedgerMetrics metrics) {
        return new StatementsListener(codec, projection, props.kafka().statementsGroup(), metrics);
    }
}
