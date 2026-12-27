package dev.akdubey.llmgateway.usage.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.config.KafkaPipelineProperties;
import dev.akdubey.llmgateway.config.StoreProfiles;
import dev.akdubey.llmgateway.config.UsageEventsProperties;
import dev.akdubey.llmgateway.usage.AsyncUsageDispatcher;
import dev.akdubey.llmgateway.usage.DatabaseOutage;
import dev.akdubey.llmgateway.usage.PipelineStatus;
import dev.akdubey.llmgateway.usage.UsageEventSink;
import dev.akdubey.llmgateway.usage.UsageRecorder;
import dev.akdubey.llmgateway.usage.UsageSchema;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;

/** The Kafka usage pipeline: topics, publisher, billing consumer and its error handling.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
@Profile(StoreProfiles.KAFKA)
public class KafkaPipelineConfiguration {

    @Bean
    UsageSchema usageSchema() {
        return new UsageSchema();
    }

    /** Created by the gateway when missing (KafkaAdmin); docker compose also creates them up front. */
    @Bean
    NewTopic usageTopic(KafkaPipelineProperties p) {
        return TopicBuilder.name(p.usageTopic()).partitions(p.partitions()).replicas(p.replicationFactor()).build();
    }

    /** Same partition count, so a dead letter keeps the partition of its original record. */
    @Bean
    NewTopic usageDeadLetterTopic(KafkaPipelineProperties p) {
        return TopicBuilder.name(p.deadLetterTopic()).partitions(p.partitions()).replicas(p.replicationFactor()).build();
    }

    // ---- producer side (API process) ----

    @Bean
    @ConditionalOnProperty(prefix = "gateway.kafka", name = "publisher-enabled", havingValue = "true", matchIfMissing = true)
    KafkaUsagePublisher kafkaUsagePublisher(KafkaTemplate<String, String> template, ObjectMapper json,
                                            UsageSchema schema, KafkaPipelineProperties p) {
        return new KafkaUsagePublisher(template, json, schema, p.usageTopic());
    }

    @Bean
    @ConditionalOnProperty(prefix = "gateway.kafka", name = "publisher-enabled", havingValue = "true", matchIfMissing = true)
    AsyncUsageDispatcher kafkaUsageSink(KafkaUsagePublisher publisher, UsageEventsProperties events) {
        return new AsyncUsageDispatcher(publisher, events.queueCapacity(), events.shutdownTimeout());
    }

    /** A billing-only worker publishes nothing. */
    @Bean
    @ConditionalOnProperty(prefix = "gateway.kafka", name = "publisher-enabled", havingValue = "false")
    UsageEventSink noKafkaUsageSink() {
        return UsageEventSink.NONE;
    }

    // ---- consumer side (needs Postgres) ----

    @Bean
    @Profile(StoreProfiles.POSTGRES)
    @ConditionalOnProperty(prefix = "gateway.kafka", name = "billing-consumer-enabled", havingValue = "true", matchIfMissing = true)
    UsageAggregationConsumer usageAggregationConsumer(UsageRecorder recorder, ObjectMapper json, UsageSchema schema) {
        return new UsageAggregationConsumer(recorder, json, schema);
    }

    /**
     * Manual acknowledgement after the database commit, exponential backoff between redeliveries,
     * then the dead-letter topic. A database outage is not the record's fault: it is retried until the
     * database is back, and the topic keeps the records behind it. The recoverer adds the exception class, message and stack trace
     * and the original topic, partition, offset, timestamp and consumer group as headers.
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> usageListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory,
            KafkaTemplate<String, String> template, KafkaPipelineProperties p) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(p.deadLetterTopic(), record.partition()));
        DefaultErrorHandler errorHandler =
                new DefaultErrorHandler(recoverer, backOff(new ExponentialBackOffWithMaxRetries(p.maxRetries()), p));
        errorHandler.addNotRetryableExceptions(PoisonMessageException.class);
        BackOff untilTheDatabaseIsBack = backOff(new ExponentialBackOff(), p);
        errorHandler.setBackOffFunction((record, ex) -> DatabaseOutage.is(ex) ? untilTheDatabaseIsBack : null);
        errorHandler.setCommitRecovered(true);
        factory.setCommonErrorHandler(errorHandler);

        @SuppressWarnings({"unchecked", "rawtypes"})
        ConcurrentKafkaListenerContainerFactory<String, String> typed = (ConcurrentKafkaListenerContainerFactory) factory;
        return typed;
    }

    private static BackOff backOff(ExponentialBackOff backOff, KafkaPipelineProperties p) {
        backOff.setInitialInterval(p.retryInitialInterval().toMillis());
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(p.retryMaxInterval().toMillis());
        return backOff;
    }

    @Bean
    ConsumerLagReader consumerLagReader(KafkaAdmin kafkaAdmin, KafkaPipelineProperties p) {
        return new ConsumerLagReader(kafkaAdmin, p.billingGroup(), p.usageTopic());
    }

    /** Publisher, consumer and lag figures in {@code GET /v1/admin/pipeline}. */
    @Bean
    PipelineStatus.Section kafkaStatus(ObjectProvider<KafkaUsagePublisher> publisher,
                                       ObjectProvider<UsageAggregationConsumer> consumer, ConsumerLagReader lag) {
        return new PipelineStatus.Section() {
            @Override
            public String name() {
                return "kafka";
            }

            @Override
            public Map<String, Object> get() {
                Map<String, Object> out = new LinkedHashMap<>();
                KafkaUsagePublisher pub = publisher.getIfAvailable();
                out.put("publisher", pub != null ? pub.stats() : Map.of("enabled", false));
                UsageAggregationConsumer con = consumer.getIfAvailable();
                out.put("billingConsumer", con != null ? con.stats() : Map.of("enabled", false));
                out.put("billingLag", lag.lag());
                return out;
            }
        };
    }
}
