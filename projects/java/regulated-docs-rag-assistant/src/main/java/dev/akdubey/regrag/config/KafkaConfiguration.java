package dev.akdubey.regrag.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.events.AnswerEvents;
import dev.akdubey.regrag.events.AnswerStatsConsumer;
import dev.akdubey.regrag.events.EventSink;
import dev.akdubey.regrag.events.KafkaDirectSink;
import dev.akdubey.regrag.events.OutboxRelay;
import dev.akdubey.regrag.events.PoisonMessageException;
import dev.akdubey.regrag.store.StatsStore;
import dev.akdubey.regrag.store.StoreOutage;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * The answer event pipeline (profile {@code kafka}): topics, the statistics consumer with retry and dead-letter
 * handling, and either the outbox relay (with Postgres) or a direct sink (without).
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("kafka")
public class KafkaConfiguration {

    /** Leaves room for the key and the error headers below the producer's and the broker's 1 MB. */
    private static final int MAX_DEAD_LETTER_VALUE = 900_000;

    /** Keyed by request id; 3 partitions so the consumer can scale to 3 instances. */
    @Bean
    NewTopic answersTopic(RegragProperties props) {
        return TopicBuilder.name(props.kafka().answersTopic()).partitions(props.kafka().partitions())
                .replicas(props.kafka().replicationFactor()).build();
    }

    /** Same partition count, so a dead-lettered record keeps its partition. */
    @Bean
    NewTopic answersDeadLetterTopic(RegragProperties props) {
        return TopicBuilder.name(props.kafka().deadLetterTopic()).partitions(props.kafka().partitions())
                .replicas(props.kafka().replicationFactor()).build();
    }

    /**
     * A failing record is retried with exponential backoff and then published to the dead-letter topic (same
     * partition), after which its offset is committed; if that publish fails, nothing is committed and the record is
     * tried again. Poison records skip the retries. While the database is not available the record is not at fault: it
     * is retried until the database is back, polling in between so that the consumer keeps its partitions.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, RegragProperties props) {
        RegragProperties.Kafka k = props.kafka();
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, e) -> new TopicPartition(k.deadLetterTopic(), record.partition())) {
            @Override
            protected ProducerRecord<Object, Object> createProducerRecord(ConsumerRecord<?, ?> record,
                    TopicPartition topicPartition, Headers headers, byte[] key, byte[] value) {
                return withoutOversizedValue(super.createProducerRecord(record, topicPartition, headers, key, value));
            }
        };
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(k.maxRetries());
        backOff.setInitialInterval(k.retryInitialInterval().toMillis());
        backOff.setMaxInterval(k.retryMaxInterval().toMillis());
        backOff.setMultiplier(2.0);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(PoisonMessageException.class);
        ExponentialBackOff outage = new ExponentialBackOff(k.retryInitialInterval().toMillis(), 2.0);
        outage.setMaxInterval(k.outageRetryMaxInterval().toMillis());
        handler.setBackOffFunction((record, e) -> StoreOutage.is(e) ? outage : null);
        handler.setCommitRecovered(true);
        return handler;
    }

    /**
     * A record that came in compressed can be larger than the producer may send, and a dead letter that cannot be
     * written would block the partition for ever. Its value is left out; the headers name its topic and offset.
     */
    private static ProducerRecord<Object, Object> withoutOversizedValue(ProducerRecord<Object, Object> letter) {
        int size = letter.value() == null ? 0 : letter.value().toString().getBytes(StandardCharsets.UTF_8).length;
        if (size <= MAX_DEAD_LETTER_VALUE) {
            return letter;
        }
        letter.headers().add("regrag-value-omitted", (size + " bytes").getBytes(StandardCharsets.UTF_8));
        return new ProducerRecord<>(letter.topic(), letter.partition(), letter.key(), null, letter.headers());
    }

    @Bean
    AnswerStatsConsumer answerStatsConsumer(ObjectMapper json, AnswerEvents events, StatsStore stats) {
        return new AnswerStatsConsumer(json, events, stats);
    }

    @Bean
    @Profile("postgres")
    @ConditionalOnProperty(name = "regrag.kafka.relay-enabled", havingValue = "true", matchIfMissing = true)
    OutboxRelay outboxRelay(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka,
            RegragProperties props) {
        return new OutboxRelay(jdbc, tx, kafka, props.kafka().outboxBatch());
    }

    @Bean
    @Profile("!postgres")
    EventSink kafkaDirectSink(KafkaTemplate<String, String> kafka, RegragProperties props) {
        return new KafkaDirectSink(kafka, props.kafka().answersTopic());
    }
}
