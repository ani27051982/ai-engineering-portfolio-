package dev.akdubey.llmobs.config;

import java.time.Duration;
import java.util.List;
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
 * @param redisKeyPrefix prefix of every Redis key (rate limits, judge cache, alert locks)
 * @param judge {@code standin} (default), {@code openai} or {@code anthropic}
 * @param judgeModel model id for a real judge
 * @param kafka topic names and consumer settings
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "llmobs")
public record LlmobsProperties(List<String> apiKeys, double ingestRatePerSecond, int ingestBurst,
                               boolean alertsEnabled, boolean onlineEvalsInProcess, boolean onlineEvalsAsync,
                               String judge, String judgeModel, Duration judgeCacheTtl, String openaiBaseUrl,
                               String anthropicBaseUrl, boolean seedDemo, String redisKeyPrefix, Kafka kafka) {

    public LlmobsProperties {
        apiKeys = apiKeys == null ? List.of() : apiKeys.stream().filter(k -> k != null && !k.isBlank()).toList();
        judge = judge == null || judge.isBlank() ? "standin" : judge;
        judgeCacheTtl = judgeCacheTtl == null ? Duration.ofDays(7) : judgeCacheTtl;
        redisKeyPrefix = redisKeyPrefix == null ? "llmobs-java:" : redisKeyPrefix;
        openaiBaseUrl = openaiBaseUrl == null ? "https://api.openai.com" : openaiBaseUrl;
        anthropicBaseUrl = anthropicBaseUrl == null ? "https://api.anthropic.com" : anthropicBaseUrl;
        kafka = kafka == null ? new Kafka("llmobs-java", 3, (short) 1, true, true, 3, Duration.ofMillis(200),
                Duration.ofMillis(200), 100) : kafka;
    }

    /**
     * Kafka settings. Topics are {@code <prefix>.spans.v1}, {@code <prefix>.alerts.v1} and
     * {@code <prefix>.online-evals.dlt}; the consumer group is {@code <prefix>.online-evals}.
     */
    public record Kafka(String topicPrefix, int partitions, short replicationFactor, boolean relayEnabled,
                        boolean consumerEnabled, int maxAttempts, Duration retryBackoff, Duration relayInterval,
                        int relayBatchSize) {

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
