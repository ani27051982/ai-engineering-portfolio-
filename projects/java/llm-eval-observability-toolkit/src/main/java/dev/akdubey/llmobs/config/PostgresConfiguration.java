package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.store.JdbcStore;
import dev.akdubey.llmobs.store.Store;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres store, active with the {@code postgres} profile (DATABASE_URL). Flyway applies {@code db/migration}
 * before the store is used.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile(StoreProfiles.POSTGRES)
public class PostgresConfiguration {

    @Bean
    Store jdbcStore(JdbcTemplate jdbc, PlatformTransactionManager tx, ObjectMapper json) {
        LoggerFactory.getLogger(PostgresConfiguration.class).info("store=postgres");
        return new JdbcStore(jdbc, new TransactionTemplate(tx), json);
    }
}
