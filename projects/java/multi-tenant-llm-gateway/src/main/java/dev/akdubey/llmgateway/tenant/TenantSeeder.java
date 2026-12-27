package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.config.GatewayProperties;
import java.util.List;
import java.util.Set;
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
 * <p>The keys in the configuration are the exception: when a tenant's configured key changes, the
 * keys configured before it are revoked. Keys issued through the admin API are never touched; the
 * label {@code config}, which that API refuses, tells the two apart. During a rollout replicas with
 * the old and the new configuration start in any order, so the newest configured key wins: a start
 * only revokes keys older than its own, and a revoked key is never made valid again. An old replica
 * that restarts therefore changes nothing (its log says that its key is revoked).
 *
 * <p>The demo keys that application.yml falls back to are public. They are for a tenant without a key:
 * a start that lacks the tenant's variable neither adds its demo key to a real one nor replaces it, and
 * a real configured key also revokes a demo key that is newer.
 *
 * @author Animesh Kumar Dubey
 */
@DependsOnDatabaseInitialization
public class TenantSeeder implements InitializingBean {

    /** Label of the keys that come from the configuration. */
    public static final String CONFIG_LABEL = "config";

    /** The defaults of ALPHA_API_KEY and BETA_API_KEY in application.yml. */
    public static final Set<String> DEMO_KEYS = Set.of("alpha-local-key", "beta-local-key");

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
        int[] inserted = new int[4];
        tx.executeWithoutResult(status -> {
            // Starting replicas take turns, so that "older" below has one meaning for all of them.
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtext('llm-gateway tenant seed'))::text")
                    .query(String.class).single();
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
                if (DEMO_KEYS.contains(t.apiKey()) && hasAnotherConfiguredKey(t)) {
                    log.warn("tenant {} is configured with its public demo key but had another key before: the demo key "
                            + "was not added or changed; is its API key variable missing?", t.id());
                    continue;
                }
                inserted[2] += jdbc.sql("""
                                INSERT INTO api_keys (key_id, tenant_id, key_hash, label, created_at)
                                VALUES (?, ?, ?, ?, clock_timestamp())
                                ON CONFLICT DO NOTHING""")
                        .params(ApiKeys.keyId(t.apiKey()), t.id(), ApiKeys.hash(t.apiKey()), CONFIG_LABEL)
                        .update();
                inserted[3] += jdbc.sql("""
                                UPDATE api_keys old SET revoked_at = now()
                                FROM api_keys mine
                                WHERE mine.key_hash = ? AND mine.tenant_id = ? AND mine.revoked_at IS NULL
                                  AND old.tenant_id = mine.tenant_id AND old.label = ?
                                  AND old.revoked_at IS NULL AND old.key_id <> mine.key_id
                                  AND (old.created_at < mine.created_at OR old.key_id = ANY(?))""")
                        .params(ApiKeys.hash(t.apiKey()), t.id(), CONFIG_LABEL,
                                DEMO_KEYS.stream().map(ApiKeys::keyId).toArray(String[]::new))
                        .update();
                warnAboutKeys(t);
            }
        });
        log.info("tenant seed: {} tenants, {} policies, {} api key hashes inserted, {} replaced keys revoked "
                + "({} configured)", inserted[0], inserted[1], inserted[2], inserted[3], properties.tenants().size());
    }

    private boolean hasAnotherConfiguredKey(GatewayProperties.TenantProperties t) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM api_keys WHERE tenant_id = ? AND label = ? AND key_id <> ?)")
                .params(t.id(), CONFIG_LABEL, ApiKeys.keyId(t.apiKey())).query(Boolean.class).single();
    }

    /** Says what this start did not change: a refused key, and keys that stay valid beside the configured one. */
    private void warnAboutKeys(GatewayProperties.TenantProperties t) {
        List<String> label = jdbc.sql("""
                        SELECT label FROM api_keys
                        WHERE key_hash = ? AND tenant_id = ? AND revoked_at IS NULL""")
                .params(ApiKeys.hash(t.apiKey()), t.id()).query(String.class).list();
        if (label.isEmpty()) {
            log.warn("the configured API key {} of tenant {} is revoked or belongs to another tenant and is refused; "
                    + "configure a new one", ApiKeys.keyId(t.apiKey()), t.id());
            return;
        }
        if (!CONFIG_LABEL.equals(label.get(0))) {
            log.warn("the configured API key {} of tenant {} was issued through the admin API: it stays valid when the "
                    + "configuration changes", ApiKeys.keyId(t.apiKey()), t.id());
        }
        List<String> newer = jdbc.sql("""
                        SELECT key_id FROM api_keys
                        WHERE tenant_id = ? AND label = ? AND key_id <> ? AND revoked_at IS NULL ORDER BY key_id""")
                .params(t.id(), CONFIG_LABEL, ApiKeys.keyId(t.apiKey())).query(String.class).list();
        if (!newer.isEmpty()) {
            log.warn("tenant {} has valid configured keys that are newer than the one configured now ({}): {}; revoke "
                    + "them in the database if they were replaced", t.id(), ApiKeys.keyId(t.apiKey()), newer);
        }
    }
}
