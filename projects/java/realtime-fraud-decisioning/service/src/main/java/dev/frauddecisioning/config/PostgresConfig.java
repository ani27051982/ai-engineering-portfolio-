package dev.frauddecisioning.config;

import dev.frauddecisioning.messaging.CaseNotifications;
import dev.frauddecisioning.messaging.JdbcCaseNotifications;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.store.JdbcDecisionStore;
import java.time.Clock;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Postgres as the system of record ({@code postgres} profile, switched on by DATABASE_URL). The DataSource
 * (HikariCP pool), transaction manager and Flyway migrations come from Spring Boot auto-configuration, which
 * application-postgres.yml enables.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("postgres")
public class PostgresConfig {

    private static final Logger log = LoggerFactory.getLogger(PostgresConfig.class);

    @Bean
    JdbcDecisionStore jdbcDecisionStore(DataSource dataSource, PlatformTransactionManager transactionManager,
                                        MessageCodec codec, Clock clock) {
        log.info("Decisions, review queue and outbox are stored in Postgres");
        return new JdbcDecisionStore(dataSource, transactionManager, codec, clock);
    }

    @Bean
    @Profile("kafka")
    CaseNotifications jdbcCaseNotifications(DataSource dataSource, PlatformTransactionManager transactionManager) {
        return new JdbcCaseNotifications(dataSource, transactionManager);
    }
}
