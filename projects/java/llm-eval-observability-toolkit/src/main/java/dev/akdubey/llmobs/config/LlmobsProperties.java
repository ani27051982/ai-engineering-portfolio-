package dev.akdubey.llmobs.config;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Service settings under {@code llmobs.*} (see application.yml). The shared rule files (prices, evaluators,
 * alert rules) are not here: they are read from {@code config/} by {@link SharedFiles}.
 *
 * @param apiKeys ingest API keys; empty means ingest is open (local default)
 * @param ingestRatePerSecond token bucket refill per API key
 * @param ingestBurst token bucket size per API key
 * @param alertsEnabled run the alert engine on a schedule (off in tests and for the demo CLI)
 * @param onlineEvalsInProcess evaluate sampled spans in-process when Kafka is off
 * @param onlineEvalsAsync run the in-process evaluation on a background thread instead of in the ingest request
 * @param seedDemo play the demo day and the offline runs into an empty store at startup
 * @param redisKeyPrefix prefix of every Redis key (rate limits, judge cache)
 * @param judge {@code standin} (default), {@code openai} or {@code anthropic}
 * @param judgeModel model id for a real judge
 * @param maxBodyBytes largest body of a write request; a larger one is answered with 413
 * @param kafka topic names and consumer settings
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "llmobs")
public record LlmobsProperties(List<String> apiKeys, double ingestRatePerSecond, int ingestBurst,
                               boolean alertsEnabled, boolean onlineEvalsInProcess, boolean onlineEvalsAsync,
                               String judge, String judgeModel, Duration judgeCacheTtl, String openaiBaseUrl,
                               String anthropicBaseUrl, boolean seedDemo, String redisKeyPrefix, long maxBodyBytes,
                               Kafka kafka) {

    static final Set<String> JUDGES = Set.of("standin", "openai", "anthropic");

    public LlmobsProperties {
        apiKeys = apiKeys == null ? List.of() : apiKeys.stream().filter(k -> k != null && !k.isBlank()).toList();
        judge = judge == null || judge.isBlank() ? "standin" : judge;
        if (!JUDGES.contains(judge)) {
            throw new ConfigException("LLMOBS_JUDGE must be standin, openai or anthropic, got '" + judge + "'");
        }
        if (!(ingestRatePerSecond > 0) || ingestBurst < 1) {
            throw new ConfigException("LLMOBS_INGEST_RATE and LLMOBS_INGEST_BURST must be positive numbers");
        }
        maxBodyBytes = maxBodyBytes == 0 ? 8L * 1024 * 1024 : maxBodyBytes;
        if (maxBodyBytes < 0) {
            throw new ConfigException("LLMOBS_MAX_BODY_BYTES must be a positive number");
        }
        judgeCacheTtl = judgeCacheTtl == null ? Duration.ofDays(7) : judgeCacheTtl;
        redisKeyPrefix = redisKeyPrefix == null ? "llmobs-java:" : redisKeyPrefix;
        openaiBaseUrl = openaiBaseUrl == null ? "https://api.openai.com" : openaiBaseUrl;
        anthropicBaseUrl = anthropicBaseUrl == null ? "https://api.anthropic.com" : anthropicBaseUrl;
        kafka = kafka == null ? new Kafka("llmobs-java", 3, (short) 1, true, true, 3, Duration.ofMillis(200),
                Duration.ofMillis(200), 100, Duration.ofDays(7)) : kafka;
    }

    /**
     * Kafka settings. Topics are {@code <prefix>.spans.v1}, {@code <prefix>.alerts.v1} and
     * {@code <prefix>.online-evals.dlt}; the consumer group is {@code <prefix>.online-evals}.
     */
    public record Kafka(String topicPrefix, int partitions, short replicationFactor, boolean relayEnabled,
                        boolean consumerEnabled, int maxAttempts, Duration retryBackoff, Duration relayInterval,
                        int relayBatchSize, Duration outboxRetention) {

        public Kafka {
            outboxRetention = outboxRetention == null ? Duration.ofDays(7) : outboxRetention;
            if (outboxRetention.isNegative() || outboxRetention.isZero()) {
                throw new ConfigException("LLMOBS_OUTBOX_RETENTION must be a positive duration like 7d");
            }
        }

        public String spansTopic() {
            return topicPrefix + ".spans.v1";
        }

        public String alertsTopic() {
            return topicPrefix + ".alerts.v1";
        }

        public String deadLetterTopic() {
            return topicPrefix + ".online-evals.dlt";
        }

        public String consumerGroup() {
            return topicPrefix + ".online-evals";
        }
    }
}
