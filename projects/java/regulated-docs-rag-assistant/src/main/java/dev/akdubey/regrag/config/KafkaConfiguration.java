package dev.akdubey.regrag.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.events.AnswerEvents;
import dev.akdubey.regrag.events.AnswerStatsConsumer;
import dev.akdubey.regrag.events.EventSink;
import dev.akdubey.regrag.events.KafkaDirectSink;
import dev.akdubey.regrag.events.OutboxRelay;
import dev.akdubey.regrag.events.PoisonMessageException;
import dev.akdubey.regrag.store.StatsStore;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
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

/**
 * The answer event pipeline (profile {@code kafka}): topics, the statistics consumer with retry and dead-letter
 * handling, and either the outbox relay (with Postgres) or a direct sink (without).
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("kafka")
public class KafkaConfiguration {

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
     * Retries a failing record with exponential backoff, then publishes it to the dead-letter topic (same
     * partition) and commits its offset. Poison records skip the retries.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, RegragProperties props) {
        RegragProperties.Kafka k = props.kafka();
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, e) -> new TopicPartition(k.deadLetterTopic(), record.partition()));
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(k.maxRetries());
        backOff.setInitialInterval(k.retryInitialInterval().toMillis());
        backOff.setMaxInterval(k.retryMaxInterval().toMillis());
        backOff.setMultiplier(2.0);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(PoisonMessageException.class);
        handler.setCommitRecovered(true);
        return handler;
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
