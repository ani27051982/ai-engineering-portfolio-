package dev.akdubey.regrag.config;

import dev.akdubey.regrag.pipeline.EngineSettings;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings under {@code regrag.*} (see application.yml). The pipeline knobs default to {@code data/SPEC.md}.
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties("regrag")
public record RegragProperties(
        @DefaultValue("data/corpus") String corpusDir,
        @DefaultValue("data/eval/golden.jsonl") String goldenPath,
        @DefaultValue Pipeline pipeline,
        @DefaultValue Embedding embedding,
        @DefaultValue Cache cache,
        @DefaultValue("120") int askRateLimitPerMinute,
        @DefaultValue("10000") int auditMemoryLimit,
        @DefaultValue Redis redis,
        @DefaultValue Kafka kafka,
        @DefaultValue Postgres postgres) {

    /** The retrieval and answer pipeline. */
    public record Pipeline(
            @DefaultValue("hybrid") String askMode,
            @DefaultValue("auto") String generator,
            @DefaultValue("true") boolean citationCheck,
            @DefaultValue("5") int askK,
            @DefaultValue("3") int answerTopN,
            @DefaultValue("50") int candidates,
            @DefaultValue("60") int rrfK,
            @DefaultValue("0.5") double minSupport,
            @DefaultValue("0.6") double citationSupport,
            @DefaultValue("160") int chunkMaxWords,
            @DefaultValue("1") int chunkOverlapSentences) {

        public EngineSettings toSettings() {
            return new EngineSettings(chunkMaxWords, chunkOverlapSentences, candidates, rrfK, askK, answerTopN,
                    minSupport, citationSupport, citationCheck, RetrievalMode.parse(askMode), generator);
        }
    }

    /** hashing (offline stand-in), openai or voyage; the pgvector column is vector(384). */
    public record Embedding(
            @DefaultValue("hashing") String provider,
            @DefaultValue("384") int dimensions,
            @DefaultValue("text-embedding-3-small") String openaiModel,
            @DefaultValue("https://api.openai.com") String openaiBaseUrl,
            @DefaultValue("voyage-3.5-lite") String voyageModel,
            @DefaultValue("https://api.voyageai.com") String voyageBaseUrl) {
    }

    public record Cache(
            @DefaultValue("5m") Duration answerTtl,
            @DefaultValue("24h") Duration embeddingTtl,
            @DefaultValue("10000") long maxEntries) {
    }

    public record Redis(@DefaultValue("regrag-java:") String keyPrefix) {
    }

    /** Topic names carry the deployment's prefix; see the README's Kafka design section. */
    public record Kafka(
            @DefaultValue("regrag-java.answers.v1") String answersTopic,
            @DefaultValue("regrag-java.answers.v1.dlt") String deadLetterTopic,
            @DefaultValue("3") int partitions,
            @DefaultValue("1") int replicationFactor,
            @DefaultValue("regrag-java-doc-stats") String statsGroup,
            @DefaultValue("true") boolean consumerEnabled,
            @DefaultValue("true") boolean relayEnabled,
            @DefaultValue("3") int maxRetries,
            @DefaultValue("200ms") Duration retryInitialInterval,
            @DefaultValue("2s") Duration retryMaxInterval,
            @DefaultValue("10s") Duration outageRetryMaxInterval,
            @DefaultValue("100") int outboxBatch) {
    }

    public record Postgres(@DefaultValue("100") int hnswEfSearch) {
    }
}
