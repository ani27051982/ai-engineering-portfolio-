package dev.akdubey.llmgateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings used when the {@code redis} profile is on.
 *
 * @param keyPrefix prefix of every key this gateway writes, so several services can share one Redis
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "gateway.redis")
public record RedisStoreProperties(String keyPrefix) {

    public RedisStoreProperties {
        keyPrefix = keyPrefix != null ? keyPrefix : "gw:";
    }
}
