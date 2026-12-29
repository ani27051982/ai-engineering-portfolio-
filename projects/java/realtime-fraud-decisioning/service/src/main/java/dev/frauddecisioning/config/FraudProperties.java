package dev.frauddecisioning.config;

import java.math.BigDecimal;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * All tunables of the decisioning pipeline, bound from the {@code fraud.*} namespace.
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(
        @DefaultValue Model model,
        @DefaultValue Thresholds thresholds,
        @DefaultValue Rules rules,
        @DefaultValue Admin admin,
        @DefaultValue Kafka kafka,
        @DefaultValue Redis redis,
        @DefaultValue Idempotency idempotency,
        @DefaultValue SignIn signIn) {

    /**
     * @param path      Spring resource location of the exported model JSON
     * @param timeoutMs time budget for one model call; slower calls fall back to rules only
     */
    public record Model(
            @DefaultValue("classpath:model/fraud_model.json") String path,
            @DefaultValue("50") long timeoutMs) {
    }

    /**
     * @param review  score at or above which a transaction goes to manual review; when unset the
     *                threshold exported with the model is used
     * @param decline score at or above which a transaction is declined
     */
    public record Thresholds(Double review, @DefaultValue("0.80") double decline) {
    }

    /**
     * @param blockedCountries        ISO 3166 alpha 2 codes that are always declined
     * @param maxAmount               amounts above this are always declined
     * @param fallbackReviewAmount    rules only mode: amounts above this go to review
     * @param fallbackVelocity1hLimit rules only mode: more prior transactions than this in one hour go to review
     */
    public record Rules(
            @DefaultValue({"KP", "IR", "SY"}) List<String> blockedCountries,
            @DefaultValue("10000") BigDecimal maxAmount,
            @DefaultValue("2000") BigDecimal fallbackReviewAmount,
            @DefaultValue("5") int fallbackVelocity1hLimit) {
    }

    /**
     * @param faultInjectionEnabled exposes /v1/admin/fault-injection so the fallback path can be shown by hand
     */
    public record Admin(@DefaultValue("false") boolean faultInjectionEnabled) {
    }

    /**
     * @param topics            topic names
     * @param partitions        partitions per topic (and per dead-letter topic) when the service creates them
     * @param replicationFactor replication factor for topics the service creates (1 for a single broker)
     * @param relay             outbox relay settings
     * @param notifier          the fraud-review-notifier consumer of the decisions topic
     * @param resolutions       the consumer of the review resolutions topic
     * @param retry             consumer retry backoff before a message is dead-lettered
     */
    public record Kafka(
            @DefaultValue Topics topics,
            @DefaultValue("3") int partitions,
            @DefaultValue("1") short replicationFactor,
            @DefaultValue Relay relay,
            @DefaultValue Listener notifier,
            @DefaultValue Listener resolutions,
            @DefaultValue Retry retry) {
    }

    public record Topics(
            @DefaultValue("fraud.decisions") String decisions,
            @DefaultValue("fraud.review-resolutions") String resolutions) {
    }

    /**
     * @param enabled    run the relay in this process
     * @param batchSize  outbox rows per publish batch
     * @param interval   wait between passes when the outbox is empty or the broker is failing
     * @param ackTimeout how long a batch waits for broker acknowledgements
     * @param retention  published outbox rows older than this are deleted
     */
    public record Relay(
            @DefaultValue("true") boolean enabled,
            @DefaultValue("200") int batchSize,
            @DefaultValue("200ms") Duration interval,
            @DefaultValue("12s") Duration ackTimeout,
            @DefaultValue("7d") Duration retention) {
    }

    /** @param groupId consumer group id; also the listener container id */
    public record Listener(@DefaultValue("true") boolean enabled, String groupId) {
    }

    public record Retry(
            @DefaultValue("3") int maxRetries,
            @DefaultValue("200ms") Duration initialInterval,
            @DefaultValue("2.0") double multiplier,
            @DefaultValue("2s") Duration maxInterval) {
    }

    /** @param keyPrefix prefix of every Redis key this service writes (feature store and idempotency) */
    public record Redis(@DefaultValue("fraud:") String keyPrefix) {
    }

    /**
     * @param ttl          how long the Redis idempotency key for a transaction id lives
     * @param inFlightWait how long a duplicate waits for another replica's decision before deciding itself
     */
    public record Idempotency(@DefaultValue("24h") Duration ttl, @DefaultValue("2s") Duration inFlightWait) {
    }

    /**
     * The Keycloak realm whose tokens are accepted (OIDC_ISSUER_URI, OIDC_AUDIENCE, OIDC_JWKS_URI, checked by
     * PlatformEnvironmentPostProcessor). Without an issuer, sign-in is off.
     *
     * @param issuer   the realm, as tokens name it
     * @param audience the name of this API; tokens for any other project are refused
     * @param jwksUri  where this process reads the realm's public keys: inside a cluster, Keycloak's own Service
     */
    public record SignIn(@DefaultValue("") String issuer, @DefaultValue("") String audience,
                         @DefaultValue("") String jwksUri) {

        public boolean isOff() {
            return issuer.isEmpty();
        }

        public URL keysUrl() {
            try {
                return URI.create(jwksUri.isEmpty() ? issuer + "/protocol/openid-connect/certs" : jwksUri).toURL();
            } catch (MalformedURLException e) {
                throw new IllegalArgumentException("OIDC_JWKS_URI is not an address: " + jwksUri, e);
            }
        }
    }
}
