package dev.akdubey.llmgateway.config;

import dev.akdubey.llmgateway.audit.AuditReader;
import dev.akdubey.llmgateway.audit.JdbcAuditReader;
import dev.akdubey.llmgateway.rag.PgVectorStore;
import dev.akdubey.llmgateway.rag.VectorStore;
import dev.akdubey.llmgateway.tenant.JdbcTenantRegistry;
import dev.akdubey.llmgateway.tenant.TenantRegistry;
import dev.akdubey.llmgateway.tenant.TenantSeeder;
import dev.akdubey.llmgateway.usage.AsyncUsageDispatcher;
import dev.akdubey.llmgateway.usage.JdbcUsageHandler;
import dev.akdubey.llmgateway.usage.JdbcUsageLedgerReader;
import dev.akdubey.llmgateway.usage.JdbcUsageReader;
import dev.akdubey.llmgateway.usage.UsageRecorder;
import java.time.Clock;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** Postgres as the system of record: tenants, keys, documents, audit and usage.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
@Profile(StoreProfiles.POSTGRES)
public class PostgresConfiguration {

    @Bean
    @ConditionalOnProperty(prefix = "gateway.postgres", name = "seed-tenants", havingValue = "true", matchIfMissing = true)
    TenantSeeder tenantSeeder(JdbcClient jdbc, TransactionTemplate tx, GatewayProperties properties) {
        return new TenantSeeder(jdbc, tx, properties);
    }

    @Bean
    TenantRegistry jdbcTenantRegistry(JdbcClient jdbc, PostgresProperties postgres) {
        return new JdbcTenantRegistry(jdbc, postgres.tenantCacheTtl());
    }

    @Bean
    VectorStore pgVectorStore(JdbcClient jdbc, JdbcTemplate jdbcTemplate, TransactionTemplate tx,
                              PostgresProperties postgres) {
        return new PgVectorStore(jdbc, jdbcTemplate, tx, postgres.hnswEfSearch());
    }

    @Bean
    @Primary
    AuditReader jdbcAuditReader(JdbcClient jdbc) {
        return new JdbcAuditReader(jdbc);
    }

    @Bean
    @Primary
    JdbcUsageReader jdbcUsageReader(JdbcClient jdbc, Clock clock) {
        return new JdbcUsageReader(jdbc, clock);
    }

    @Bean
    @Primary
    JdbcUsageLedgerReader jdbcUsageLedgerReader(JdbcClient jdbc) {
        return new JdbcUsageLedgerReader(jdbc);
    }

    @Bean
    UsageRecorder usageRecorder(JdbcClient jdbc, TransactionTemplate tx) {
        return new UsageRecorder(jdbc, tx);
    }

    /** Without Kafka, usage events go from the bounded buffer straight to Postgres. */
    @Bean
    @Profile("!" + StoreProfiles.KAFKA)
    AsyncUsageDispatcher jdbcUsageSink(UsageRecorder recorder, UsageEventsProperties events) {
        return new AsyncUsageDispatcher(new JdbcUsageHandler(recorder), events.queueCapacity(),
                events.shutdownTimeout());
    }
}
