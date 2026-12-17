package dev.akdubey.llmgateway.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The bounded buffer between the request path and the usage event sink (Kafka or Postgres).
 *
 * @param queueCapacity   events held in memory before new ones are dropped (and counted)
 * @param shutdownTimeout how long shutdown waits for the buffer to drain
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "gateway.usage-events")
public record UsageEventsProperties(Integer queueCapacity, Duration shutdownTimeout) {

    public UsageEventsProperties {
        queueCapacity = queueCapacity != null ? queueCapacity : 10_000;
        shutdownTimeout = shutdownTimeout != null ? shutdownTimeout : Duration.ofSeconds(10);
    }
}
