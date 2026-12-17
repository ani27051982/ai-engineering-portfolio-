package dev.akdubey.llmgateway.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings used when the {@code kafka} profile is on.
 *
 * @param usageTopic             topic for usage and audit events, keyed by tenant id
 * @param deadLetterTopic        where records that fail all retries, or are poison, are sent
 * @param partitions             partitions when the gateway creates the topics
 * @param replicationFactor      replication factor when the gateway creates the topics
 * @param publisherEnabled       publish usage events (the API process)
 * @param billingConsumerEnabled run the {@code gateway-billing} aggregation consumer (needs postgres)
 * @param billingGroup           consumer group id of the aggregation consumer
 * @param consumerConcurrency    listener threads; more than the partition count is wasted
 * @param maxRetries             redeliveries after the first failure before dead-lettering
 * @param retryInitialInterval   first backoff, doubled on each retry
 * @param retryMaxInterval       cap on the backoff
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "gateway.kafka")
public record KafkaPipelineProperties(
        String usageTopic,
        String deadLetterTopic,
        Integer partitions,
        Short replicationFactor,
        Boolean publisherEnabled,
        Boolean billingConsumerEnabled,
        String billingGroup,
        Integer consumerConcurrency,
        Integer maxRetries,
        Duration retryInitialInterval,
        Duration retryMaxInterval) {

    public KafkaPipelineProperties {
        usageTopic = usageTopic != null ? usageTopic : "gateway.usage";
        deadLetterTopic = deadLetterTopic != null ? deadLetterTopic : usageTopic + ".DLT";
        partitions = partitions != null ? partitions : 3;
        replicationFactor = replicationFactor != null ? replicationFactor : 1;
        publisherEnabled = publisherEnabled != null ? publisherEnabled : true;
        billingConsumerEnabled = billingConsumerEnabled != null ? billingConsumerEnabled : true;
        billingGroup = billingGroup != null ? billingGroup : "gateway-billing";
        consumerConcurrency = consumerConcurrency != null ? consumerConcurrency : 3;
        maxRetries = maxRetries != null ? maxRetries : 3;
        retryInitialInterval = retryInitialInterval != null ? retryInitialInterval : Duration.ofMillis(200);
        retryMaxInterval = retryMaxInterval != null ? retryMaxInterval : Duration.ofSeconds(2);
    }
}
