package dev.akdubey.llmgateway.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pgvector.PGvector;
import dev.akdubey.llmgateway.config.GatewayProperties;
import dev.akdubey.llmgateway.config.StoreProfiles;
import dev.akdubey.llmgateway.rag.Embedder;
import dev.akdubey.llmgateway.rag.ScoredChunk;
import dev.akdubey.llmgateway.rag.VectorStore;
import dev.akdubey.llmgateway.tenant.ApiKeys;
import dev.akdubey.llmgateway.tenant.TenantRegistry;
import dev.akdubey.llmgateway.tenant.TenantSeeder;
import dev.akdubey.llmgateway.usage.JdbcUsageLedgerReader;
import dev.akdubey.llmgateway.usage.JdbcUsageReader;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageEventSink;
import dev.akdubey.llmgateway.usage.UsageLedgerReader;
import dev.akdubey.llmgateway.usage.UsageRecorder;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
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

    private GatewayInstance startWith(String ownSchema, Map<String, Object> extra) {
        Map<String, Object> props = new LinkedHashMap<>(GatewayInstance.postgresProperties(ownSchema));
        props.putAll(extra);
        return GatewayInstance.start(List.of("test", "postgres"), props);
    }

    /** Tenants alpha and beta, with this key for alpha (a list has to be overridden as a whole). */
    private static Map<String, Object> configuredKey(String alphaKey) {
        Map<String, Object> props = new LinkedHashMap<>();
        Map.of("alpha", alphaKey, "beta", "beta-test-key").forEach((id, key) -> {
            String tenant = "gateway.tenants[" + ("alpha".equals(id) ? 0 : 1) + "].";
            props.put(tenant + "id", id);
            props.put(tenant + "api-key", key);
            props.put(tenant + "allowed-models", "fast");
            props.put(tenant + "requests-per-minute", 1000);
            props.put(tenant + "monthly-token-budget", 1000);
        });
        return props;
    }

    /** A configured key that was changed stops working; keys from the admin API and the newer key are untouched. */
    @Test
    void changedConfigKeyIsRevokedAndAnOldReplicaCannotUndoIt() {
        String own = "gw_it_" + GatewayInstance.suffix();
        try {
            String issued;
            try (GatewayInstance first = startWith(own, configuredKey("first-key"))) {
                assertThat(first.get("/v1/tenant", "X-Api-Key", "first-key").status()).isEqualTo(200);
                issued = first.post("/v1/admin/tenants/alpha/api-keys", "X-Admin-Key", "test-admin-key",
                        Map.of("label", "partner")).body().get("apiKey").asText();
            }
            try (GatewayInstance second = startWith(own, configuredKey("second-key"))) {
                assertThat(second.get("/v1/tenant", "X-Api-Key", "first-key").status()).isEqualTo(401);
                assertThat(second.get("/v1/tenant", "X-Api-Key", "second-key").status()).isEqualTo(200);
                assertThat(second.get("/v1/tenant", "X-Api-Key", issued).status()).isEqualTo(200);
                assertThat(second.get("/v1/tenant", "X-Api-Key", "beta-test-key").status()).isEqualTo(200);
            }
            // During the rollout a replica that still has the old configuration restarts.
            try (GatewayInstance old = startWith(own, configuredKey("first-key"))) {
                assertThat(old.get("/v1/tenant", "X-Api-Key", "first-key").status()).isEqualTo(401);
                assertThat(old.get("/v1/tenant", "X-Api-Key", "second-key").status()).isEqualTo(200);
                assertThat(old.get("/v1/tenant", "X-Api-Key", issued).status()).isEqualTo(200);
            }
        } finally {
            GatewayInstance.dropSchema(own);
        }
    }

    private static void seed(GatewayInstance replica, String apiKey) {
        var tenant = new GatewayProperties.TenantProperties("keys", apiKey, Set.of("fast"), 1, 1, null);
        new TenantSeeder(replica.bean(JdbcClient.class), replica.bean(TransactionTemplate.class),
                new GatewayProperties("admin-key", null, null, null, null, List.of(tenant))).afterPropertiesSet();
    }

    private static List<String> validKeys(GatewayInstance replica, String... candidates) {
        Set<String> valid = Set.copyOf(replica.bean(JdbcClient.class)
                .sql("SELECT key_id FROM api_keys WHERE tenant_id = 'keys' AND revoked_at IS NULL")
                .query(String.class).list());
        return Stream.of(candidates).filter(k -> valid.contains(ApiKeys.keyId(k))).toList();
    }

    /** One start without ALPHA_API_KEY falls back to the public demo key; it must not take the place of the real one. */
    @Test
    void startWithoutTheKeyVariableDoesNotReplaceTheRealKeyByTheDemoKey() {
        String own = "gw_it_" + GatewayInstance.suffix();
        try (GatewayInstance replica = startWith(own, Map.of())) {
            seed(replica, "alpha-local-key");
            assertThat(validKeys(replica, "alpha-local-key", "prod")).containsExactly("alpha-local-key");
            seed(replica, "prod");
            assertThat(validKeys(replica, "alpha-local-key", "prod")).containsExactly("prod");

            seed(replica, "alpha-local-key");
            seed(replica, "beta-local-key"); // never seen by this tenant before
            assertThat(validKeys(replica, "alpha-local-key", "beta-local-key", "prod")).containsExactly("prod");

            // Versions before this one added the demo key beside the real one, as the newer key.
            replica.bean(JdbcClient.class).sql("UPDATE api_keys SET revoked_at = NULL, created_at = now() "
                    + "WHERE key_id = ?").param(ApiKeys.keyId("alpha-local-key")).update();
            seed(replica, "prod");
            assertThat(validKeys(replica, "alpha-local-key", "prod")).containsExactly("prod");
        } finally {
            GatewayInstance.dropSchema(own);
        }
    }

    /** Two keys that a configuration change leaves valid; the log has to say so. */
    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void keysThatStayValidBesideTheConfiguredOneAreNamedInTheLog(CapturedOutput log) {
        String own = "gw_it_" + GatewayInstance.suffix();
        try (GatewayInstance replica = startWith(own, Map.of())) {
            // Before configured keys were followed, k1 -> k2 -> k1 left both valid.
            seed(replica, "k1");
            seed(replica, "k2");
            replica.bean(JdbcClient.class).sql("UPDATE api_keys SET revoked_at = NULL WHERE key_id = ?")
                    .param(ApiKeys.keyId("k1")).update();
            assertThat(log).doesNotContain("newer than the one configured now");
            seed(replica, "k1");
            assertThat(validKeys(replica, "k1", "k2")).containsExactly("k1", "k2");
            assertThat(log).contains("newer than the one configured now (" + ApiKeys.keyId("k1") + "): ["
                    + ApiKeys.keyId("k2") + "]");

            // A key from the admin API that is put into the configuration keeps its label.
            String issued = replica.bean(TenantRegistry.class).issueKey("keys", "partner").apiKey();
            seed(replica, issued);
            assertThat(log).contains(ApiKeys.keyId(issued) + " of tenant keys was issued through the admin API");
            seed(replica, "k3");
            assertThat(validKeys(replica, "k1", "k2", issued, "k3")).containsExactly(issued, "k3");
        } finally {
            GatewayInstance.dropSchema(own);
        }
    }

    /** Replicas with different configurations that start at the same moment leave one valid configured key. */
    @Test
    void replicasThatStartTogetherAgreeOnOneConfiguredKey() throws Exception {
        String own = "gw_it_" + GatewayInstance.suffix();
        try (GatewayInstance replica = startWith(own, Map.of())) {
            JdbcClient ownJdbc = replica.bean(JdbcClient.class);
            try (ExecutorService pool = Executors.newFixedThreadPool(4)) {
                List<Future<?>> starts = new ArrayList<>();
                for (int i = 0; i < 40; i++) {
                    String key = "rollout-" + i / 10 + "-" + i % 4;
                    var tenant = new GatewayProperties.TenantProperties("rollout", key, Set.of("fast"), 1, 1, null);
                    var config = new GatewayProperties("admin-key", null, null, null, null, List.of(tenant));
                    starts.add(pool.submit(new TenantSeeder(ownJdbc, replica.bean(TransactionTemplate.class),
                            config)::afterPropertiesSet));
                }
                for (Future<?> start : starts) {
                    start.get(20, TimeUnit.SECONDS);
                }
            }
            assertThat(ownJdbc.sql("SELECT count(*) FILTER (WHERE revoked_at IS NULL) = 1 AND count(*) = 16 "
                    + "FROM api_keys WHERE tenant_id = 'rollout'").query(Boolean.class).single()).isTrue();
        } finally {
            GatewayInstance.dropSchema(own);
        }
    }

    /** Without Redis the budget is counted in the process, but a restart must not hand it out again. */
    @Test
    void budgetWithoutRedisStartsFromTheLedgerAfterARestart() {
        String own = "gw_it_" + GatewayInstance.suffix();
        try {
            startWith(own, Map.of()).close();
            try (Connection c = GatewayInstance.adminConnection(); Statement s = c.createStatement()) {
                s.execute("INSERT INTO " + own + ".usage_daily (tenant_id, usage_date, requests, prompt_tokens) "
                        + "VALUES ('tiny', (now() AT TIME ZONE 'UTC')::date, 1, 40)");
            } catch (java.sql.SQLException e) {
                throw new IllegalStateException(e);
            }
            try (GatewayInstance restarted = startWith(own, Map.of())) {
                var chat = restarted.chat("tiny-test-key", "is there anything left");
                assertThat(chat.status()).isEqualTo(429);
                assertThat(chat.body().get("error").asText()).isEqualTo("token_budget_exceeded");
                assertThat(restarted.get("/v1/usage", "X-Api-Key", "tiny-test-key").body().get("remainingTokens")
                        .asLong()).isZero();
            }
        } finally {
            GatewayInstance.dropSchema(own);
        }
    }

    /** A budget counter that could not read the ledger at first must not find its own requests there later. */
    @Test
    void lateSeedOfTheLocalBudgetLeavesOutTheRequestsItHasCounted() {
        JdbcUsageReader reader = gateway.bean(JdbcUsageReader.class);
        YearMonth month = YearMonth.of(2031, 5);
        Instant counterStarted = Instant.parse("2031-05-31T23:00:00Z");
        for (Map.Entry<String, Long> e : Map.of("2031-04-30T23:59:59Z", 1L, "2031-05-01T00:00:00Z", 10L,
                "2031-05-31T22:59:59Z", 100L, "2031-05-31T23:00:00Z", 1_000L, "2031-06-01T00:00:00Z", 10_000L)
                .entrySet()) {
            gateway.bean(UsageRecorder.class).record(new UsageEvent(UsageEvent.SCHEMA_VERSION,
                    "req_000000" + GatewayInstance.suffix(), Instant.parse(e.getKey()), "tiny", "POST", "/v1/chat",
                    200, 4, "fast", "echo", "echo-fast", false, true, e.getValue(), 0, e.getValue(), BigDecimal.ZERO));
        }

        assertThat(reader.tokensUsed("tiny", month)).isEqualTo(1_110);
        assertThat(reader.tokensUsedBefore("tiny", month, counterStarted)).isEqualTo(110);
        // A counter that is made for a month after it began, or before (a request that crosses the month).
        assertThat(reader.tokensUsedBefore("tiny", month, Instant.parse("2031-06-02T00:00:00Z"))).isEqualTo(1_110);
        assertThat(reader.tokensUsedBefore("tiny", month, Instant.parse("2031-04-30T00:00:00Z"))).isZero();
    }

    @Test
    void usageEventsWaitForADatabaseThatIsAway() {
        String id = "req_00000000" + GatewayInstance.suffix().substring(0, 8);
        GatewayInstance.simulateOutage(jdbc, schema, id, 3);
        gateway.bean(UsageEventSink.class).accept(new UsageEvent(UsageEvent.SCHEMA_VERSION, id, Instant.now(), "tiny",
                "POST", "/v1/chat", 200, 4, "fast", "echo", "echo-fast", false, true, 3, 4, 7, BigDecimal.ZERO));

        GatewayInstance.await("ledger row after the outage", Duration.ofSeconds(15), () -> jdbc.queryForObject(
                "SELECT count(*) FROM usage_ledger WHERE request_id = ?", Integer.class, id) == 1);
    }
}
