package dev.akdubey.llmgateway.usage;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * The usage sink for the offline default. With the kafka profile the sink publishes to Kafka
 * ({@code KafkaPipelineConfiguration}); with postgres and without kafka it writes to Postgres
 * directly ({@code PostgresConfiguration}).
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
public class UsageConfiguration {

    @Bean
    @Profile("!kafka & !postgres")
    UsageEventSink noUsageSink() {
        return UsageEventSink.NONE;
    }
}
