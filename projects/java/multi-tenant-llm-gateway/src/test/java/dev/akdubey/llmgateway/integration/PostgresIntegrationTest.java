package dev.akdubey.llmgateway.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pgvector.PGvector;
import dev.akdubey.llmgateway.config.StoreProfiles;
import dev.akdubey.llmgateway.rag.Embedder;
import dev.akdubey.llmgateway.rag.ScoredChunk;
import dev.akdubey.llmgateway.rag.VectorStore;
import dev.akdubey.llmgateway.usage.JdbcUsageLedgerReader;
import dev.akdubey.llmgateway.usage.UsageLedgerReader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The gateway with the postgres profile against a real PostgreSQL with pgvector. Each run uses
 * its own schema, dropped at the end.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresIntegrationTest {

    private final String schema = "gw_it_" + GatewayInstance.suffix();
    private GatewayInstance gateway;
    private JdbcTemplate jdbc;

    @BeforeAll
    void start() {
        gateway = GatewayInstance.start(List.of("test", "postgres"), GatewayInstance.postgresProperties(schema));
        jdbc = gateway.bean(JdbcTemplate.class);
    }

    @AfterAll
    void stop() {
        if (gateway != null) {
            gateway.close();
        }
        GatewayInstance.dropSchema(schema);
    }

    private static Map<String, Object> ragChat(String prompt) {
        return Map.of("model", "fast", "useRag", true, "messages", List.of(Map.of("role", "user", "content", prompt)));
    }

    @Test
    void vectorSearchNeverReturnsAnotherTenantsChunks() {
        assertThat(gateway.post("/v1/tenants/alpha/documents", "X-Api-Key", "alpha-test-key", Map.of(
                "documentId", "alpha-secrets",
                "text", "The Falcon project launch codename is ORCHID. Falcon ships in the spring release.")).status())
                .isEqualTo(201);
        assertThat(gateway.post("/v1/tenants/beta/documents", "X-Api-Key", "beta-test-key", Map.of(
                "documentId", "beta-handbook",
                "text", "Beta support hours are nine to five. Refunds are processed within ten days.")).status())
                .isEqualTo(201);

        var alpha = gateway.chat("alpha-test-key", ragChat("What is the Falcon launch codename?"));
        assertThat(alpha.body().at("/ragSources/0/documentId").asText()).isEqualTo("alpha-secrets");
        assertThat(alpha.body().get("content").asText()).contains("ORCHID");

        var beta = gateway.chat("beta-test-key", ragChat("What is the Falcon launch codename?"));
        assertThat(beta.status()).isEqualTo(200);
        assertThat(beta.body().has("ragSources")).isFalse();
        assertThat(beta.body().get("content").asText()).doesNotContain("ORCHID");

        // Directly against the store, with no score cut-off: only beta's own chunks can come back.
        float[] query = gateway.bean(Embedder.class).embed("Falcon launch codename ORCHID");
        List<ScoredChunk> hits = gateway.bean(VectorStore.class).search("beta", query, 50, -1.0);
        assertThat(hits).isNotEmpty().allSatisfy(h -> {
            assertThat(h.chunk().tenantId()).isEqualTo("beta");
            assertThat(h.chunk().text()).doesNotContain("ORCHID");
        });
        assertThat(jdbc.queryForObject("SELECT count(*) FROM document_chunks WHERE content LIKE '%ORCHID%'",
                Integer.class)).isEqualTo(1);
    }

    @Test
    void hnswIndexServesTheTenantFilteredQuery() {
        float[] query = gateway.bean(Embedder.class).embed("on-call rotation");
        List<String> plan = gateway.bean(TransactionTemplate.class).execute(status -> {
            // Tiny tables are cheaper to sort, so the planner would not pick the index on its own;
            // with sorting and the other scan types off, the plan shows whether HNSW can serve
            // ORDER BY embedding <=> ? under the tenant filter.
            jdbc.execute("SET LOCAL enable_seqscan = off");
            jdbc.execute("SET LOCAL enable_bitmapscan = off");
            jdbc.execute("SET LOCAL enable_sort = off");
            return jdbc.queryForList("EXPLAIN SELECT document_id FROM document_chunks WHERE tenant_id = 'alpha' "
                    + "ORDER BY embedding <=> '" + new PGvector(query) + "'::vector LIMIT 3", String.class);
        });
        assertThat(String.join("\n", plan)).contains("Index Scan using document_chunks_embedding_hnsw")
                .contains("Filter: (tenant_id = 'alpha'::text)");
    }

    @Test
    void rowLevelSecurityHidesOtherTenantsEvenWithoutATenantFilter() throws Exception {
        gateway.post("/v1/tenants/alpha/documents", "X-Api-Key", "alpha-test-key",
                Map.of("documentId", "rls-a", "text", "Alpha only text about rotation."));
        gateway.post("/v1/tenants/beta/documents", "X-Api-Key", "beta-test-key",
                Map.of("documentId", "rls-b", "text", "Beta only text about refunds."));
        String role = "gw_it_rls_" + GatewayInstance.suffix();
        try (Connection c = GatewayInstance.adminConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE ROLE " + role + " NOLOGIN");
            s.execute("GRANT USAGE ON SCHEMA " + schema + " TO " + role);
            s.execute("GRANT SELECT ON " + schema + ".document_chunks TO " + role);
            try {
                c.setAutoCommit(false);
                s.execute("SET LOCAL ROLE " + role);
                // No tenant bound: the policies match nothing.
                assertThat(tenants(s)).isEmpty();
                s.execute("SELECT set_config('app.tenant_id', 'alpha', true)");
                // The query has no tenant filter, yet only alpha's rows are visible.
                assertThat(tenants(s)).containsExactly("alpha");
                c.rollback();
                c.setAutoCommit(true);
                // A superuser (the local test login) bypasses RLS: both tenants exist.
                assertThat(tenants(s)).containsExactly("alpha", "beta");
            } finally {
                c.setAutoCommit(true);
                s.execute("DROP OWNED BY " + role);
                s.execute("DROP ROLE " + role);
            }
        }
    }

    private List<String> tenants(Statement s) throws Exception {
        List<String> out = new ArrayList<>();
        try (ResultSet rs = s.executeQuery("SELECT DISTINCT tenant_id FROM " + schema + ".document_chunks ORDER BY 1")) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return out;
    }

    @Test
    void apiKeysAreStoredOnlyAsHashes() {
        var issued = gateway.post("/v1/admin/tenants/beta/api-keys", "X-Admin-Key", "test-admin-key",
                Map.of("label", "integration"));
        assertThat(issued.status()).isEqualTo(201);
        String key = issued.body().get("apiKey").asText();

        assertThat(gateway.get("/v1/usage", "X-Api-Key", key).body().get("tenantId").asText()).isEqualTo("beta");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM api_keys WHERE key_hash = sha256(convert_to(?, 'UTF8'))",
                Integer.class, key)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM api_keys WHERE label LIKE ? OR key_id LIKE ?",
                Integer.class, "%" + key + "%", "%" + key + "%")).isZero();
        // The four configured tenants were seeded with their hashes, plus the key issued above.
        assertThat(jdbc.queryForObject("SELECT count(*) FROM api_keys", Integer.class)).isEqualTo(5);
    }

    @Test
    void servedRequestsLandInTheLedgerAndDailyTotalsExactlyOnce() {
        var first = gateway.chat("limited-test-key", "ledger check one");
        var hit = gateway.chat("limited-test-key", "Ledger check ONE");
        var rejected = gateway.chat("no-such-key", "who");
        assertThat(first.status()).isEqualTo(200);
        assertThat(hit.body().get("cached").asBoolean()).isTrue();
        assertThat(rejected.status()).isEqualTo(401);

        GatewayInstance.await("usage rows", Duration.ofSeconds(10), () -> jdbc.queryForObject(
                "SELECT count(*) FROM audit_records WHERE request_id IN (?, ?, ?)", Integer.class,
                first.requestId(), hit.requestId(), rejected.requestId()) == 3);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM usage_ledger WHERE tenant_id = 'limited'", Integer.class))
                .isEqualTo(2);
        Map<String, Object> daily = jdbc.queryForMap(
                "SELECT requests, cache_hits, prompt_tokens + completion_tokens AS tokens FROM usage_daily "
                        + "WHERE tenant_id = 'limited' AND usage_date = ?", LocalDate.now(ZoneOffset.UTC));
        assertThat(daily).containsEntry("requests", 2L).containsEntry("cache_hits", 1L)
                .containsEntry("tokens", first.body().at("/usage/totalTokens").asLong());
        assertThat(jdbc.queryForObject("SELECT tenant_id FROM audit_records WHERE request_id = ?", String.class,
                rejected.requestId())).isEqualTo("unauthenticated");

        var usage = gateway.get("/v1/usage", "X-Api-Key", "limited-test-key").body();
        assertThat(usage.get("requests").asLong()).isEqualTo(2);
        assertThat(usage.get("cacheHits").asLong()).isEqualTo(1);
    }

    @Test
    void consoleReadEndpointsServeDocumentsAndLedgerFromPostgres() {
        assertThat(gateway.bean(UsageLedgerReader.class)).isInstanceOf(JdbcUsageLedgerReader.class);
        assertThat(gateway.post("/v1/tenants/beta/documents", "X-Api-Key", "beta-test-key",
                Map.of("documentId", "console-doc", "text", "Console listing check for the pgvector store.")).status())
                .isEqualTo(201);
        var served = gateway.chat("beta-test-key", "console ledger one");
        var hit = gateway.chat("beta-test-key", "Console LEDGER one");
        assertThat(hit.body().get("cached").asBoolean()).isTrue();
        GatewayInstance.await("ledger rows", Duration.ofSeconds(10), () -> jdbc.queryForObject(
                "SELECT count(*) FROM usage_ledger WHERE request_id IN (?, ?)", Integer.class,
                served.requestId(), hit.requestId()) == 2);

        var docs = gateway.get("/v1/tenants/beta/documents", "X-Api-Key", "beta-test-key").body();
        List<String> docIds = new ArrayList<>();
        docs.forEach(d -> docIds.add(d.get("documentId").asText()));
        assertThat(docIds).contains("console-doc").doesNotContain("alpha-secrets", "rls-a");

        var records = gateway.get("/v1/usage/records?limit=1000", "X-Api-Key", "beta-test-key").body();
        assertThat(records.size()).isEqualTo(jdbc.queryForObject(
                "SELECT count(*) FROM usage_ledger WHERE tenant_id = 'beta'", Integer.class));
        assertThat(records.get(0).get("requestId").asText()).isEqualTo(hit.requestId());
        assertThat(records.get(0).get("cacheHit").asBoolean()).isTrue();
        assertThat(records.get(1).get("totalTokens").asLong()).isEqualTo(served.body().at("/usage/totalTokens").asLong());

        var breakdown = gateway.get("/v1/usage/breakdown", "X-Api-Key", "beta-test-key").body();
        assertThat(breakdown.get("tenantId").asText()).isEqualTo("beta");
        var fast = breakdown.get("rows").get(0);
        assertThat(fast.get("model").asText()).isEqualTo("fast");
        assertThat(fast.get("providerModel").asText()).isEqualTo("echo-fast");
        assertThat(fast.get("requests").asLong()).isEqualTo(records.size());
        assertThat(fast.get("cacheHits").asLong()).isGreaterThanOrEqualTo(1);
    }

    /**
     * The sslmode of DATABASE_URL reaches the server through the JDBC conversion: with sslmode=disable the
     * session is unencrypted; with sslmode=require it is encrypted when the server has TLS on, and refused when it
     * has not (as the CI service container and the local compose Postgres have).
     */
    @Test
    void sslmodeOfTheDatabaseUrlReachesTheServer() throws Exception {
        String base = System.getenv("DATABASE_URL").replaceAll("[?&]sslmode=[^&]*", "");
        String sep = base.contains("?") ? "&" : "?";

        Map<String, Object> disabled = StoreProfiles.databaseProperties(base + sep + "sslmode=disable");
        boolean serverHasTls;
        try (Connection c = connect(disabled); Statement s = c.createStatement()) {
            ResultSet rs = s.executeQuery("SELECT current_setting('ssl') = 'on', "
                    + "(SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid())");
            rs.next();
            serverHasTls = rs.getBoolean(1);
            assertThat(rs.getBoolean(2)).isFalse();
        }

        Map<String, Object> required = StoreProfiles.databaseProperties(base + sep + "sslmode=require");
        assertThat((String) required.get("gateway.derived.datasource.url")).endsWith("sslmode=require");
        if (serverHasTls) {
            try (Connection c = connect(required); Statement s = c.createStatement()) {
                ResultSet rs = s.executeQuery("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()");
                rs.next();
                assertThat(rs.getBoolean(1)).isTrue();
            }
        } else {
            assertThatThrownBy(() -> connect(required).close())
                    .hasMessageContaining("does not support SSL");
        }
    }

    private static Connection connect(Map<String, Object> db) throws java.sql.SQLException {
        return DriverManager.getConnection((String) db.get("gateway.derived.datasource.url"),
                (String) db.get("gateway.derived.datasource.username"),
                (String) db.get("gateway.derived.datasource.password"));
    }
}
