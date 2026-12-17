package dev.akdubey.ledger;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point of the idempotent payments ledger: a double-entry journal behind a payment state machine, with
 * idempotency keys on every mutating call, reconciliation of processor settlement files and a transactional
 * outbox relayed to Kafka. Runs fully in memory without configuration; DATABASE_URL, REDIS_URL and
 * KAFKA_BOOTSTRAP_SERVERS switch on Postgres, Redis and Kafka.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class LedgerApplication {

    public static void main(String[] args) {
        SpringApplication.run(LedgerApplication.class, args);
    }
}
