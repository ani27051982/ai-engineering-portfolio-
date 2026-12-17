package dev.akdubey.ledger.config;

import dev.akdubey.ledger.idempotency.JdbcIdempotencyStore;
import dev.akdubey.ledger.statements.JdbcStatementProjection;
import dev.akdubey.ledger.store.JdbcLedgerStore;
import dev.akdubey.ledger.store.SpringTransactor;
import java.time.Clock;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Postgres as the system of record ({@code postgres} profile, switched on by DATABASE_URL): journal, balances,
 * payments, idempotency keys, outbox, reconciliations and statements. DataSource (HikariCP), transaction manager
 * and Flyway come from Spring Boot auto-configuration, which application-postgres.yml enables.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile("postgres")
public class PostgresConfig {

    private static final Logger log = LoggerFactory.getLogger(PostgresConfig.class);

    @Bean
    SpringTransactor springTransactor(PlatformTransactionManager transactionManager) {
        return new SpringTransactor(transactionManager);
    }

    @Bean
    JdbcLedgerStore jdbcLedgerStore(DataSource dataSource, PlatformTransactionManager transactionManager,
                                    Clock clock) {
        log.info("Ledger, payments, idempotency keys and outbox are stored in Postgres");
        return new JdbcLedgerStore(dataSource, transactionManager, clock);
    }

    @Bean
    JdbcIdempotencyStore jdbcIdempotencyStore(DataSource dataSource, PlatformTransactionManager transactionManager) {
        return new JdbcIdempotencyStore(dataSource, transactionManager);
    }

    @Bean
    JdbcStatementProjection jdbcStatementProjection(DataSource dataSource,
                                                    PlatformTransactionManager transactionManager, Clock clock) {
        return new JdbcStatementProjection(dataSource, transactionManager, clock);
    }
}
