package dev.akdubey.llmgateway.cache;

import dev.akdubey.llmgateway.config.GatewayProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * Spring config that provides the Caffeine response cache when the redis
 * profile is off.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
public class CacheConfiguration {

    @Bean
    @Profile("!redis")
    ResponseCache caffeineResponseCache(GatewayProperties properties) {
        return new CaffeineResponseCache(properties);
    }
}
