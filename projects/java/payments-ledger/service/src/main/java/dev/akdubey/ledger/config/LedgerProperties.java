package dev.akdubey.ledger.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * All tunables of the ledger service, bound from the {@code ledger.*} namespace.
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "ledger")
public record LedgerProperties(
        @DefaultValue Ids ids,
        @DefaultValue Idempotency idempotency,
        @DefaultValue Processor processor,
        @DefaultValue Kafka kafka,
        @DefaultValue Redis redis,
        @DefaultValue Relay relay) {

    /**
     * @param seed when set, ids come from a seeded generator (demo and regression tests only, never production)
     */
    public record Ids(Long seed) {
    }

    /**
     * @param ttl         how long a key and its stored response are kept (24h, like Stripe)
     * @param lockTimeout after this, an IN_PROGRESS key left by a crashed request may be taken over
     */
    public record Idempotency(@DefaultValue("24h") Duration ttl, @DefaultValue("30s") Duration lockTimeout) {
    }

    /**
     * @param maxAmount the simulated processor declines authorizations above this many minor units
     */
    public record Processor(@DefaultValue("5000000") long maxAmount) {
    }

    /**
     * @param topicPrefix       prefix of every topic and consumer group, for example {@code ledger-java}
     * @param partitions        partitions of the payment events topic and its dead-letter topic
     * @param replicationFactor 1 for the local single broker, 3 on a managed cluster
     */
    public record Kafka(
            @DefaultValue("ledger-java") String topicPrefix,
            @DefaultValue("3") int partitions,
            @DefaultValue("1") short replicationFactor,
            @DefaultValue("true") boolean statementsEnabled,
            @DefaultValue Retry retry) {

        public String paymentEventsTopic() {
            return topicPrefix + ".payment-events.v1";
        }

        public String deadLetterTopic() {
            return paymentEventsTopic() + ".dlt";
        }

        public String statementsGroup() {
            return topicPrefix + ".merchant-statements";
        }
    }

    /** Consumer retries before a record goes to the dead-letter topic. */
    public record Retry(
            @DefaultValue("3") int maxRetries,
            @DefaultValue("200ms") Duration initialInterval,
            @DefaultValue("2.0") double multiplier,
            @DefaultValue("2s") Duration maxInterval) {
    }

    /** @param keyPrefix prefix of every Redis key this service writes */
    public record Redis(@DefaultValue("ledger-java:") String keyPrefix) {
    }

    /** Outbox relay pacing. */
    public record Relay(
            @DefaultValue("true") boolean enabled,
            @DefaultValue("200") int batchSize,
            @DefaultValue("200ms") Duration interval,
            @DefaultValue("12s") Duration ackTimeout,
            @DefaultValue("7d") Duration retention) {
    }
}
