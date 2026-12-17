package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.config.GatewayProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Inserts the tenants of {@code gateway.tenants}, their policies and the hashes of their API keys
 * when they are missing. Existing rows are never changed, so policy edits made in the database
 * survive restarts; application.yml only seeds an empty database.
 *
 * @author Animesh Kumar Dubey
 */
@DependsOnDatabaseInitialization
public class TenantSeeder implements InitializingBean {

    private static final Logger log = LoggerFactory.getLogger(TenantSeeder.class);

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final GatewayProperties properties;

    public TenantSeeder(JdbcClient jdbc, TransactionTemplate tx, GatewayProperties properties) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.properties = properties;
    }

    @Override
    public void afterPropertiesSet() {
        int[] inserted = new int[3];
        tx.executeWithoutResult(status -> {
            for (GatewayProperties.TenantProperties t : properties.tenants()) {
                inserted[0] += jdbc.sql("""
                                INSERT INTO tenants (tenant_id, display_name) VALUES (?, ?)
                                ON CONFLICT (tenant_id) DO NOTHING""")
                        .params(t.id(), t.id()).update();
                inserted[1] += jdbc.sql("""
                                INSERT INTO tenant_policies
                                    (tenant_id, allowed_models, allowed_tools, requests_per_minute, monthly_token_budget)
                                VALUES (?, ?, ?, ?, ?)
                                ON CONFLICT (tenant_id) DO NOTHING""")
                        .params(t.id(), t.allowedModels().stream().sorted().toArray(String[]::new),
                                t.allowedTools().stream().sorted().toArray(String[]::new),
                                t.requestsPerMinute(), t.monthlyTokenBudget())
                        .update();
                inserted[2] += jdbc.sql("""
                                INSERT INTO api_keys (key_id, tenant_id, key_hash, label) VALUES (?, ?, ?, 'config')
                                ON CONFLICT DO NOTHING""")
                        .params(ApiKeys.keyId(t.apiKey()), t.id(), ApiKeys.hash(t.apiKey()))
                        .update();
            }
        });
        log.info("tenant seed: {} tenants, {} policies, {} api key hashes inserted ({} configured)",
                inserted[0], inserted[1], inserted[2], properties.tenants().size());
    }
}
