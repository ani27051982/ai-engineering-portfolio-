package dev.akdubey.regrag.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.cache.AnswerCache;
import dev.akdubey.regrag.cache.LocalAnswerCache;
import dev.akdubey.regrag.cache.LocalRateLimiter;
import dev.akdubey.regrag.cache.RateLimiter;
import dev.akdubey.regrag.cache.RedisAnswerCache;
import dev.akdubey.regrag.cache.RedisEmbeddingCache;
import dev.akdubey.regrag.cache.RedisRateLimiter;
import dev.akdubey.regrag.events.AnswerEvents;
import dev.akdubey.regrag.events.EventSink;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.store.AuditStore;
import dev.akdubey.regrag.store.DocumentStore;
import dev.akdubey.regrag.store.InMemoryAuditStore;
import dev.akdubey.regrag.store.InMemoryDocumentStore;
import dev.akdubey.regrag.store.InMemoryStatsStore;
import dev.akdubey.regrag.store.JdbcAuditStore;
import dev.akdubey.regrag.store.JdbcDocumentStore;
import dev.akdubey.regrag.store.JdbcStatsStore;
import dev.akdubey.regrag.store.PgChunkIndex;
import dev.akdubey.regrag.store.StatsStore;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Picks the store behind each concern from the active profiles, which {@link StoreProfiles} switches on from
 * {@code DATABASE_URL}, {@code REDIS_URL} and {@code KAFKA_BOOTSTRAP_SERVERS}. Without them everything is in memory.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
public class StoreConfiguration {

    @Bean
    AnswerEvents answerEvents(ObjectMapper json) {
        return new AnswerEvents(json);
    }

    /** Offline: everything in memory; statistics updated straight from the ask path unless Kafka is on. */
    @Configuration(proxyBeanMethods = false)
    @Profile("!postgres")
    static class InMemoryStores {

        @Bean
        DocumentStore documentStore() {
            return new InMemoryDocumentStore();
        }

        @Bean
        AuditStore auditStore(RegragProperties props) {
            return new InMemoryAuditStore(props.auditMemoryLimit());
        }

        @Bean
        StatsStore statsStore() {
            return new InMemoryStatsStore();
        }

        @Bean
        @Profile("!kafka")
        EventSink directStatsSink(StatsStore stats) {
            return (requestId, event) -> stats.apply(requestId, event);
        }
    }

    /** Postgres is the system of record: documents, chunks (pgvector), audit, outbox and statistics. */
    @Configuration(proxyBeanMethods = false)
    @Profile("postgres")
    static class PostgresStores {

        @Bean
        TransactionTemplate transactionTemplate(PlatformTransactionManager tm) {
            return new TransactionTemplate(tm);
        }

        @Bean
        DocumentStore documentStore(JdbcTemplate jdbc, TransactionTemplate tx) {
            return new JdbcDocumentStore(jdbc, tx);
        }

        @Bean
        PgChunkIndex pgChunkIndex(JdbcTemplate jdbc, TransactionTemplate tx, RegragProperties props) {
            return new PgChunkIndex(jdbc, tx, props.postgres().hnswEfSearch());
        }

        @Bean
        JdbcStatsStore statsStore(JdbcTemplate jdbc, TransactionTemplate tx) {
            return new JdbcStatsStore(jdbc, tx);
        }

        /** With Kafka the event goes to the outbox; without it the statistics change in the audit transaction. */
        @Bean
        AuditStore auditStore(JdbcTemplate jdbc, TransactionTemplate tx, ObjectMapper json, RegragProperties props,
                JdbcStatsStore stats, Environment env) {
            boolean kafka = env.acceptsProfiles(Profiles.of(StoreProfiles.KAFKA));
            return new JdbcAuditStore(jdbc, tx, json, kafka ? props.kafka().answersTopic() : null,
                    kafka ? null : stats);
        }

        @Bean
        EventSink eventSink() {
            return EventSink.NONE;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Profile("!redis")
    static class LocalCaches {

        @Bean
        AnswerCache answerCache(RegragProperties props) {
            return new LocalAnswerCache(props.cache().answerTtl(), props.cache().maxEntries());
        }

        @Bean
        RateLimiter rateLimiter(RegragProperties props, Clock clock) {
            return new LocalRateLimiter(props.askRateLimitPerMinute(), clock);
        }
    }

    /** Redis holds shared, rebuildable state only: answer and embedding caches and the rate limit windows. */
    @Configuration(proxyBeanMethods = false)
    @Profile("redis")
    static class RedisCaches {

        @Bean
        AnswerCache answerCache(StringRedisTemplate redis, RegragProperties props) {
            return new RedisAnswerCache(redis, props.redis().keyPrefix(), props.cache().answerTtl());
        }

        @Bean
        EmbeddingCache embeddingCache(StringRedisTemplate redis, RegragProperties props) {
            return new RedisEmbeddingCache(redis, props.redis().keyPrefix(), props.cache().embeddingTtl());
        }

        @Bean
        RateLimiter rateLimiter(StringRedisTemplate redis, RegragProperties props, Clock clock) {
            return new RedisRateLimiter(redis, props.redis().keyPrefix(), props.askRateLimitPerMinute(), clock);
        }
    }
}
