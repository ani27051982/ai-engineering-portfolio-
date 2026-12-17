package dev.akdubey.ledger.config;

import dev.akdubey.ledger.idempotency.IdempotencyService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Periodic cleanup: idempotency keys past their 24h expiry are deleted every ten minutes. Expired keys are also
 * ignored on read, so this only bounds the table size.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class Housekeeping {

    private static final Logger log = LoggerFactory.getLogger(Housekeeping.class);

    private final IdempotencyService idempotency;

    public Housekeeping(IdempotencyService idempotency) {
        this.idempotency = idempotency;
    }

    @Scheduled(initialDelayString = "PT1M", fixedDelayString = "PT10M")
    public void purgeExpiredKeys() {
        try {
            int n = idempotency.purgeExpired();
            if (n > 0) {
                log.info("Purged {} expired idempotency keys", n);
            }
        } catch (RuntimeException e) {
            log.warn("Idempotency key purge failed: {}", e.toString());
        }
    }
}
