package dev.akdubey.llmgateway.tenant;

import java.util.Optional;

/**
 * Resolves API keys to tenants. {@link ConfigTenantRegistry} serves the tenants in
 * application.yml from memory; {@link JdbcTenantRegistry} reads them from Postgres.
 *
 * @author Animesh Kumar Dubey
 */
public interface TenantRegistry {

    Optional<Tenant> findByApiKey(String apiKey);

    Optional<Tenant> findById(String id);

    /** Creates a new key for the tenant and returns the plaintext once. */
    IssuedKey issueKey(String tenantId, String label);
}
