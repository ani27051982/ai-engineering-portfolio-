package dev.akdubey.llmgateway.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings used when the {@code postgres} profile is on.
 *
 * @param tenantCacheTtl how long an API key lookup is cached per instance (revocation delay)
 * @param hnswEfSearch   {@code hnsw.ef_search} set per vector query; higher finds more rows that
 *                       survive the tenant filter, at some cost in latency
 * @param seedTenants    insert tenants, policies and API key hashes from {@code gateway.tenants}
 *                       when they are missing (existing rows are never overwritten)
 *
 * @author Animesh Kumar Dubey
 */
@ConfigurationProperties(prefix = "gateway.postgres")
public record PostgresProperties(Duration tenantCacheTtl, Integer hnswEfSearch, Boolean seedTenants) {

    public PostgresProperties {
        tenantCacheTtl = tenantCacheTtl != null ? tenantCacheTtl : Duration.ofSeconds(30);
        hnswEfSearch = hnswEfSearch != null ? hnswEfSearch : 100;
        seedTenants = seedTenants != null ? seedTenants : true;
    }
}
