package dev.akdubey.llmgateway.tenant;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Tenants, policies and API key hashes from Postgres. A lookup hashes the presented key and
 * reads it through the unique index on {@code api_keys.key_hash}. Results (including misses) are
 * cached per instance for {@code gateway.postgres.tenant-cache-ttl}, which is also the longest a
 * revoked key or a changed policy can still be in effect on an instance.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcTenantRegistry implements TenantRegistry {

    private static final String SELECT = """
            SELECT t.tenant_id, p.allowed_models, p.allowed_tools, p.requests_per_minute, p.monthly_token_budget
            FROM tenants t
            JOIN tenant_policies p ON p.tenant_id = t.tenant_id
            """;

    private final JdbcClient jdbc;
    private final Cache<String, Optional<Tenant>> byKeyHash;

    public JdbcTenantRegistry(JdbcClient jdbc, Duration cacheTtl) {
        this.jdbc = jdbc;
        this.byKeyHash = Caffeine.newBuilder().expireAfterWrite(cacheTtl).maximumSize(100_000).build();
    }

    @Override
    public Optional<Tenant> findByApiKey(String apiKey) {
        if (apiKey == null || apiKey.isBlank()) {
            return Optional.empty();
        }
        byte[] hash = ApiKeys.hash(apiKey);
        return byKeyHash.get(ApiKeys.hashHex(apiKey), hex -> jdbc.sql(SELECT + """
                        JOIN api_keys k ON k.tenant_id = t.tenant_id
                        WHERE k.key_hash = ? AND k.revoked_at IS NULL AND t.active
                        """)
                .param(hash)
                .query(JdbcTenantRegistry::map)
                .optional());
    }

    @Override
    public Optional<Tenant> findById(String id) {
        return jdbc.sql(SELECT + " WHERE t.tenant_id = ? AND t.active").param(id).query(JdbcTenantRegistry::map).optional();
    }

    @Override
    public IssuedKey issueKey(String tenantId, String label) {
        findById(tenantId).orElseThrow(() -> new NoSuchElementException(tenantId));
        String key = ApiKeys.newKey();
        jdbc.sql("INSERT INTO api_keys (key_id, tenant_id, key_hash, label) VALUES (?, ?, ?, ?)")
                .params(ApiKeys.keyId(key), tenantId, ApiKeys.hash(key), label)
                .update();
        byKeyHash.invalidate(ApiKeys.hashHex(key));
        return new IssuedKey(tenantId, ApiKeys.keyId(key), key);
    }

    private static Tenant map(ResultSet rs, int row) throws SQLException {
        return new Tenant(rs.getString("tenant_id"), strings(rs.getArray("allowed_models")),
                rs.getInt("requests_per_minute"), rs.getLong("monthly_token_budget"),
                strings(rs.getArray("allowed_tools")));
    }

    private static Set<String> strings(Array array) throws SQLException {
        return array == null ? Set.of() : Set.of((String[]) array.getArray());
    }
}
