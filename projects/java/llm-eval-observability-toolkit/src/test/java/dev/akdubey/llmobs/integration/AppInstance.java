package dev.akdubey.llmobs.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.LlmobsApplication;
import dev.akdubey.llmobs.config.StoreProfiles;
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

/**
 * One real service process for the integration tests: the Spring Boot application on a random port with the
 * given profiles, called over HTTP. Several can run side by side, like replicas. Every run uses its own Postgres
 * schema, Redis key prefix and Kafka topic prefix (under {@code llmobs-java}), removed at the end.
 *
 * @author Animesh Kumar Dubey
 */
final class AppInstance implements AutoCloseable {

    static final ObjectMapper JSON = new ObjectMapper();

    private final ConfigurableApplicationContext context;
    private final HttpClient http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY)
            .connectTimeout(Duration.ofSeconds(5)).build();
    private final String baseUrl;

    private AppInstance(ConfigurableApplicationContext context) {
        this.context = context;
        this.baseUrl = "http://localhost:" + context.getEnvironment().getProperty("local.server.port");
    }

    static AppInstance start(List<String> profiles, Map<String, Object> properties) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("server.port", 0);
        props.put("llmobs.stores.auto-activate", false);
        props.put("llmobs.alerts-enabled", false);
        props.put("llmobs.online-evals-async", false);
        props.putAll(properties);
        // As command-line arguments, so they win over application-*.yml.
        String[] args = props.entrySet().stream().map(e -> "--" + e.getKey() + "=" + e.getValue())
                .toArray(String[]::new);
        return new AppInstance(new SpringApplicationBuilder(LlmobsApplication.class)
                .profiles(profiles.toArray(String[]::new)).run(args));
    }

    <T> T bean(Class<T> type) {
        return context.getBean(type);
    }

    Response post(String path, String apiKey, Object body) {
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .header("Content-Type", "application/json").timeout(Duration.ofSeconds(30))
                    .POST(HttpRequest.BodyPublishers.ofString(body instanceof String s ? s
                            : JSON.writeValueAsString(body)));
            if (apiKey != null) {
                b.header("X-API-Key", apiKey);
            }
            return Response.of(http.send(b.build(), HttpResponse.BodyHandlers.ofString()));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    Response get(String path) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(30))
                    .GET().build();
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
            JsonNode body = null;
            if (text != null && !text.isBlank() && (text.startsWith("{") || text.startsWith("["))) {
                body = JSON.readTree(text);
            }
            return new Response(raw.statusCode(), body, raw);
        }

        String header(String name) {
            return raw.headers().firstValue(name).orElse(null);
        }
    }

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

    /** Postgres settings that put every table of this run in its own schema. */
    static Map<String, Object> postgresProperties(String schema) {
        Map<String, Object> db = StoreProfiles.databaseProperties(System.getenv("DATABASE_URL"));
        String url = (String) db.get("llmobs.derived.datasource.url");
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("spring.datasource.url", url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema);
        props.put("spring.datasource.username", db.getOrDefault("llmobs.derived.datasource.username", ""));
        props.put("spring.datasource.password", db.getOrDefault("llmobs.derived.datasource.password", ""));
        props.put("spring.flyway.schemas", schema);
        return props;
    }

    /** Redis settings from REDIS_URL (database 14 locally). */
    static Map<String, Object> redisProperties() {
        Map<String, Object> props = new LinkedHashMap<>();
        StoreProfiles.redisProperties(System.getenv("REDIS_URL")).forEach((k, v) -> props.put(
                k.replace("llmobs.derived.redis.", "spring.data.redis."), v));
        props.put("spring.data.redis.ssl.enabled", props.remove("spring.data.redis.ssl"));
        return props;
    }

    static void dropSchema(String schema) {
        Map<String, Object> db = StoreProfiles.databaseProperties(System.getenv("DATABASE_URL"));
        try (Connection c = DriverManager.getConnection((String) db.get("llmobs.derived.datasource.url"),
                (String) db.get("llmobs.derived.datasource.username"),
                (String) db.get("llmobs.derived.datasource.password")); Statement s = c.createStatement()) {
            s.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
