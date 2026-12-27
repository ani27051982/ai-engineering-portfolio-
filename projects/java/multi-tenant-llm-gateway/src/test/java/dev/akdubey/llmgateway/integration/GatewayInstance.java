package dev.akdubey.llmgateway.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.LlmGatewayApplication;
import dev.akdubey.llmgateway.config.StoreProfiles;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * One real gateway process for integration tests: a full Spring Boot application on a random
 * port with the given profiles, called over HTTP. Several can run side by side, like replicas.
 *
 * @author Animesh Kumar Dubey
 */
final class GatewayInstance implements AutoCloseable {

    static final ObjectMapper JSON = new ObjectMapper();

    private final ConfigurableApplicationContext context;
    private final HttpClient http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY)
            .connectTimeout(Duration.ofSeconds(5)).build();
    private final String baseUrl;

    private GatewayInstance(ConfigurableApplicationContext context) {
        this.context = context;
        this.baseUrl = "http://localhost:" + context.getEnvironment().getProperty("local.server.port");
    }

    static GatewayInstance start(List<String> profiles, Map<String, Object> properties) {
        Map<String, Object> props = new LinkedHashMap<>(properties);
        props.put("server.port", 0);
        props.put("gateway.stores.auto-activate", false);
        // As command-line arguments, so they win over application-*.yml (builder properties would not).
        String[] args = props.entrySet().stream().map(e -> "--" + e.getKey() + "=" + e.getValue())
                .toArray(String[]::new);
        ConfigurableApplicationContext ctx = new SpringApplicationBuilder(LlmGatewayApplication.class)
                .profiles(profiles.toArray(String[]::new))
                .run(args);
        return new GatewayInstance(ctx);
    }

    <T> T bean(Class<T> type) {
        return context.getBean(type);
    }

    Response chat(String apiKey, String prompt) {
        return chat(apiKey, Map.of("model", "fast", "messages", List.of(Map.of("role", "user", "content", prompt))));
    }

    Response chat(String apiKey, Map<String, Object> body) {
        return post("/v1/chat", "X-Api-Key", apiKey, body);
    }

    Response post(String path, String header, String value, Object body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .header(header, value).header("Content-Type", "application/json")
                    .timeout(Duration.ofSeconds(10))
                    .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body))).build();
            return Response.of(http.send(request, HttpResponse.BodyHandlers.ofString()));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    Response get(String path, String header, String value) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path)).header(header, value)
                    .timeout(Duration.ofSeconds(10)).GET().build();
            return Response.of(http.send(request, HttpResponse.BodyHandlers.ofString()));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        context.close();
    }

    record Response(int status, JsonNode body, HttpResponse<String> raw) {
        static Response of(HttpResponse<String> raw) throws Exception {
            String text = raw.body();
            return new Response(raw.statusCode(), text == null || text.isBlank() ? null : JSON.readTree(text), raw);
        }

        String requestId() {
            return raw.headers().firstValue("X-Request-Id").orElseThrow();
        }
    }

    // ---- helpers shared by the integration tests ----

    static String suffix() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 10);
    }

    static void await(String what, Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("timed out after " + timeout + " waiting for " + what);
    }

    /** Postgres settings that put every table of this test run in its own schema. */
    static Map<String, Object> postgresProperties(String schema) {
        Map<String, Object> db = StoreProfiles.databaseProperties(System.getenv("DATABASE_URL"));
        String url = (String) db.get("gateway.derived.datasource.url");
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("spring.datasource.url", url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema + ",public");
        props.put("spring.datasource.username", db.getOrDefault("gateway.derived.datasource.username", ""));
        props.put("spring.datasource.password", db.getOrDefault("gateway.derived.datasource.password", ""));
        props.put("spring.flyway.schemas", schema);
        return props;
    }

    static Connection adminConnection() throws SQLException {
        Map<String, Object> db = StoreProfiles.databaseProperties(System.getenv("DATABASE_URL"));
        return DriverManager.getConnection((String) db.get("gateway.derived.datasource.url"),
                (String) db.get("gateway.derived.datasource.username"),
                (String) db.get("gateway.derived.datasource.password"));
    }

    /**
     * Postgres answers "the database system is starting up" (57P03) to the first {@code failures}
     * attempts to write this request, as during a restart.
     */
    static void simulateOutage(JdbcTemplate jdbc, String schema, String requestId, int failures) {
        String name = schema + ".outage_" + requestId;
        jdbc.execute("CREATE SEQUENCE " + name);
        jdbc.execute("CREATE FUNCTION " + name + "() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                + "IF nextval('" + name + "') <= " + failures + " THEN "
                + "RAISE EXCEPTION 'the database system is starting up' USING ERRCODE = '57P03'; END IF; "
                + "RETURN NEW; END $$");
        jdbc.execute("CREATE TRIGGER outage_" + requestId + " BEFORE INSERT ON " + schema + ".audit_records "
                + "FOR EACH ROW WHEN (NEW.request_id = '" + requestId + "') EXECUTE FUNCTION " + name + "()");
    }

    static void dropSchema(String schema) {
        try (Connection c = adminConnection(); Statement s = c.createStatement()) {
            s.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
