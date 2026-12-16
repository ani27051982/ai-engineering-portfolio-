package dev.akdubey.llmgateway.config;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.util.StringUtils;

/**
 * Wires the three optional stores to the portfolio-wide environment variables.
 *
 * <ul>
 *   <li>{@link Activation} runs before config files are read. It translates {@code DATABASE_URL}
 *       ({@code postgresql://user:pass@host:5432/db}), {@code REDIS_URL} ({@code redis://host:6379/N})
 *       and {@code KAFKA_BOOTSTRAP_SERVERS} into {@code gateway.derived.*} properties that the
 *       profile files reference, and switches on the {@code postgres}, {@code redis} and
 *       {@code kafka} profiles for the variables that are set (unless
 *       {@code gateway.stores.auto-activate=false}).</li>
 *   <li>{@link Exclusions} runs after config files are read. It excludes the Spring Boot
 *       auto-configuration of every store whose profile is off, so the offline default creates
 *       no DataSource, Flyway, Redis or Kafka client.</li>
 * </ul>
 */
public final class StoreProfiles {

    public static final String POSTGRES = "postgres";
    public static final String REDIS = "redis";
    public static final String KAFKA = "kafka";

    static final List<String> POSTGRES_AUTO_CONFIG = List.of(
            "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
            "org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration",
            "org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
            "org.springframework.boot.autoconfigure.jdbc.JdbcClientAutoConfiguration",
            "org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration");
    static final List<String> REDIS_AUTO_CONFIG = List.of(
            "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration",
            "org.springframework.boot.autoconfigure.data.redis.RedisReactiveAutoConfiguration",
            "org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration");
    static final List<String> KAFKA_AUTO_CONFIG = List.of(
            "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration");

    private StoreProfiles() {
    }

    /** Before config data: environment variables to properties and profiles. */
    public static final class Activation implements EnvironmentPostProcessor, Ordered {

        @Override
        public int getOrder() {
            return ConfigDataEnvironmentPostProcessor.ORDER - 1;
        }

        @Override
        public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
            boolean autoActivate = environment.getProperty("gateway.stores.auto-activate", Boolean.class, true);
            Map<String, Object> derived = new LinkedHashMap<>();
            List<String> profiles = new ArrayList<>();

            String databaseUrl = environment.getProperty("DATABASE_URL");
            if (StringUtils.hasText(databaseUrl)) {
                derived.putAll(databaseProperties(databaseUrl));
                profiles.add(POSTGRES);
            }
            String redisUrl = environment.getProperty("REDIS_URL");
            if (StringUtils.hasText(redisUrl)) {
                derived.putAll(redisProperties(redisUrl));
                profiles.add(REDIS);
            }
            String kafka = environment.getProperty("KAFKA_BOOTSTRAP_SERVERS");
            if (StringUtils.hasText(kafka)) {
                derived.put("gateway.derived.kafka.bootstrap-servers", kafka.strip());
                profiles.add(KAFKA);
            }
            if (!derived.isEmpty()) {
                environment.getPropertySources().addLast(new MapPropertySource("gatewayStoreUrls", derived));
            }
            if (autoActivate) {
                Set<String> active = new LinkedHashSet<>(Arrays.asList(environment.getActiveProfiles()));
                profiles.stream().filter(p -> !active.contains(p)).forEach(environment::addActiveProfile);
            }
        }
    }

    /** After config data: exclude the auto-configuration of stores that are off. */
    public static final class Exclusions implements EnvironmentPostProcessor, Ordered {

        @Override
        public int getOrder() {
            return Ordered.LOWEST_PRECEDENCE;
        }

        @Override
        public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
            Set<String> active = Set.of(environment.getActiveProfiles());
            List<String> exclude = new ArrayList<>(Binder.get(environment)
                    .bind("spring.autoconfigure.exclude", Bindable.listOf(String.class))
                    .orElse(List.of()));
            if (!active.contains(POSTGRES)) {
                exclude.addAll(POSTGRES_AUTO_CONFIG);
            }
            if (!active.contains(REDIS)) {
                exclude.addAll(REDIS_AUTO_CONFIG);
            }
            if (!active.contains(KAFKA)) {
                exclude.addAll(KAFKA_AUTO_CONFIG);
            }
            environment.getPropertySources().addFirst(new MapPropertySource("gatewayStoreExclusions",
                    Map.of("spring.autoconfigure.exclude", String.join(",", new LinkedHashSet<>(exclude)))));
        }
    }

    /** {@code postgresql://user:pass@host:5432/db?sslmode=require} to JDBC url, user and password. */
    public static Map<String, Object> databaseProperties(String url) {
        URI uri = URI.create(url.strip());
        String scheme = uri.getScheme();
        if (!"postgresql".equals(scheme) && !"postgres".equals(scheme)) {
            throw new IllegalArgumentException("DATABASE_URL must start with postgresql://");
        }
        int port = uri.getPort() > 0 ? uri.getPort() : 5432;
        StringBuilder jdbc = new StringBuilder("jdbc:postgresql://").append(uri.getHost()).append(':').append(port)
                .append(uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath());
        if (uri.getRawQuery() != null) {
            jdbc.append('?').append(uri.getRawQuery());
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("gateway.derived.datasource.url", jdbc.toString());
        String[] userInfo = userInfo(uri);
        if (userInfo[0] != null) {
            props.put("gateway.derived.datasource.username", userInfo[0]);
        }
        if (userInfo[1] != null) {
            props.put("gateway.derived.datasource.password", userInfo[1]);
        }
        return props;
    }

    /** {@code redis://[:password@]host:6379/N} or {@code rediss://...} to host, port, database, password, ssl. */
    public static Map<String, Object> redisProperties(String url) {
        URI uri = URI.create(url.strip());
        if (!"redis".equals(uri.getScheme()) && !"rediss".equals(uri.getScheme())) {
            throw new IllegalArgumentException("REDIS_URL must start with redis:// or rediss://");
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("gateway.derived.redis.host", uri.getHost());
        props.put("gateway.derived.redis.port", uri.getPort() > 0 ? uri.getPort() : 6379);
        String path = uri.getPath() == null ? "" : uri.getPath().replace("/", "");
        props.put("gateway.derived.redis.database", path.isEmpty() ? 0 : Integer.parseInt(path));
        props.put("gateway.derived.redis.ssl", "rediss".equals(uri.getScheme()));
        String[] userInfo = userInfo(uri);
        if (userInfo[1] != null) {
            props.put("gateway.derived.redis.password", userInfo[1]);
        }
        if (userInfo[0] != null && !userInfo[0].isEmpty()) {
            props.put("gateway.derived.redis.username", userInfo[0]);
        }
        return props;
    }

    private static String[] userInfo(URI uri) {
        String raw = uri.getRawUserInfo();
        if (raw == null) {
            return new String[] {null, null};
        }
        int colon = raw.indexOf(':');
        String user = colon >= 0 ? raw.substring(0, colon) : raw;
        String password = colon >= 0 ? raw.substring(colon + 1) : null;
        return new String[] {decode(user), password == null ? null : decode(password)};
    }

    private static String decode(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }
}
