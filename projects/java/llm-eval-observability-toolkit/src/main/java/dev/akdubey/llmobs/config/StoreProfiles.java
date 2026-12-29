package dev.akdubey.llmobs.config;

import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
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
 *       ({@code postgresql://user:pass@host:5432/db?sslmode=require}), {@code REDIS_URL}
 *       ({@code redis://host:6379/N} or {@code rediss://} with an optional {@code REDIS_CA_CERT}) and
 *       {@code KAFKA_BOOTSTRAP_SERVERS} into {@code llmobs.derived.*} properties that the profile files
 *       reference, turns the {@code KAFKA_SECURITY_PROTOCOL} / {@code KAFKA_SASL_*} variables into
 *       {@code spring.kafka.properties.*} (see {@link KafkaSecurity}), and switches on the {@code postgres},
 *       {@code redis} and {@code kafka} profiles for the variables that are set (unless
 *       {@code llmobs.stores.auto-activate=false}). Invalid values stop the startup with a message that
 *       names the variable.</li>
 *   <li>{@link Exclusions} runs after config files are read. It excludes the Spring Boot
 *       auto-configuration of every store whose profile is off, so the offline default creates
 *       no DataSource, Flyway, Redis or Kafka client.</li>
 * </ul>
 *
 * @author Animesh Kumar Dubey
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
            boolean autoActivate = environment.getProperty("llmobs.stores.auto-activate", Boolean.class, true);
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
                derived.putAll(RedisTls.caProperties(redisUrl, environment.getProperty("REDIS_CA_CERT")));
                profiles.add(REDIS);
            }
            String kafka = environment.getProperty("KAFKA_BOOTSTRAP_SERVERS");
            if (StringUtils.hasText(kafka)) {
                derived.put("llmobs.derived.kafka.bootstrap-servers", kafka.strip());
                profiles.add(KAFKA);
            }
            // Validated whether or not Kafka is on, so a broken setting fails at startup with a clear message.
            derived.putAll(KafkaSecurity.fromEnvironment(environment::getProperty).springProperties());
            validateKafkaTopicSettings(environment);
            if (!derived.isEmpty()) {
                environment.getPropertySources().addLast(new MapPropertySource("llmobsStoreUrls", derived));
            }
            if (autoActivate) {
                Set<String> active = new LinkedHashSet<>(Arrays.asList(environment.getActiveProfiles()));
                profiles.stream().filter(p -> !active.contains(p)).forEach(environment::addActiveProfile);
            }
        }
    }

    /**
     * {@code KAFKA_REPLICATION_FACTOR} (default 1), {@code KAFKA_CREATE_TOPICS} (default true) and
     * {@code KAFKA_COMPRESSION_TYPE} (default lz4) are read by application-kafka.yml; checked here so a typo fails
     * at startup with the variable's name.
     */
    static void validateKafkaTopicSettings(ConfigurableEnvironment environment) {
        String replication = environment.getProperty("KAFKA_REPLICATION_FACTOR");
        if (StringUtils.hasText(replication)) {
            int value;
            try {
                value = Integer.parseInt(replication.strip());
            } catch (NumberFormatException e) {
                value = 0;
            }
            if (value < 1 || value > Short.MAX_VALUE) {
                throw new ConfigException("KAFKA_REPLICATION_FACTOR must be a positive whole number, got '"
                        + replication + "'");
            }
        }
        String compression = environment.getProperty("KAFKA_COMPRESSION_TYPE");
        if (compression != null && !COMPRESSION_TYPES.contains(compression)) {
            throw new ConfigException("KAFKA_COMPRESSION_TYPE must be one of " + String.join(", ", COMPRESSION_TYPES)
                    + ", got '" + compression + "'");
        }
        String create = environment.getProperty("KAFKA_CREATE_TOPICS");
        if (StringUtils.hasText(create)
                && !Set.of("true", "false").contains(create.strip().toLowerCase(Locale.ROOT))) {
            throw new ConfigException("KAFKA_CREATE_TOPICS must be true or false, got '" + create + "'");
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
            environment.getPropertySources().addFirst(new MapPropertySource("llmobsStoreExclusions",
                    Map.of("spring.autoconfigure.exclude", String.join(",", new LinkedHashSet<>(exclude)))));
        }
    }

    /** What the producer can send; Event Hubs accepts only gzip and none. */
    static final List<String> COMPRESSION_TYPES = List.of("none", "gzip", "snappy", "lz4", "zstd");

    /** The libpq sslmode values, which pgJDBC accepts with the same meaning. */
    static final List<String> SSL_MODES = List.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full");

    /**
     * {@code postgresql://user:pass@host:5432/db?sslmode=require} (the form Terraform writes into the runtime
     * secret) to JDBC url, user and password. The query string, {@code sslmode} included, is kept: pgJDBC encrypts
     * with {@code require} without checking the server certificate, and checks it against {@code sslrootcert}
     * with {@code verify-ca} or {@code verify-full}. Without {@code sslmode} pgJDBC uses {@code prefer}.
     */
    public static Map<String, Object> databaseProperties(String url) {
        URI uri = parse("DATABASE_URL", url);
        String scheme = uri.getScheme();
        if (!"postgresql".equals(scheme) && !"postgres".equals(scheme)) {
            throw new ConfigException("DATABASE_URL must start with postgresql://");
        }
        requireHost("DATABASE_URL", uri);
        String sslMode = queryParameter(uri, "sslmode");
        if (sslMode != null && !SSL_MODES.contains(sslMode)) {
            throw new ConfigException("DATABASE_URL sslmode must be one of " + String.join(", ", SSL_MODES)
                    + ", got '" + sslMode + "'");
        }
        int port = uri.getPort() > 0 ? uri.getPort() : 5432;
        StringBuilder jdbc = new StringBuilder("jdbc:postgresql://").append(uri.getHost()).append(':').append(port)
                .append(uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath());
        if (uri.getRawQuery() != null) {
            jdbc.append('?').append(uri.getRawQuery());
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("llmobs.derived.datasource.url", jdbc.toString());
        String[] userInfo = userInfo(uri);
        if (userInfo[0] != null) {
            props.put("llmobs.derived.datasource.username", userInfo[0]);
        }
        if (userInfo[1] != null) {
            props.put("llmobs.derived.datasource.password", userInfo[1]);
        }
        return props;
    }

    /** {@code redis://[:password@]host:6379/N} or {@code rediss://...} to host, port, database, password, ssl. */
    public static Map<String, Object> redisProperties(String url) {
        URI uri = parse("REDIS_URL", url);
        if (!"redis".equals(uri.getScheme()) && !"rediss".equals(uri.getScheme())) {
            throw new ConfigException("REDIS_URL must start with redis:// or rediss://");
        }
        requireHost("REDIS_URL", uri);
        String path = uri.getPath() == null ? "" : uri.getPath().replace("/", "");
        if (!path.matches("[0-9]{0,4}")) {
            throw new ConfigException("REDIS_URL must end with the number of a database, like redis://host:6379/0");
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("llmobs.derived.redis.host", uri.getHost());
        props.put("llmobs.derived.redis.port", uri.getPort() > 0 ? uri.getPort() : 6379);
        props.put("llmobs.derived.redis.database", path.isEmpty() ? 0 : Integer.parseInt(path));
        props.put("llmobs.derived.redis.ssl", "rediss".equals(uri.getScheme()));
        String[] userInfo = userInfo(uri);
        if (userInfo[1] != null) {
            props.put("llmobs.derived.redis.password", userInfo[1]);
        }
        if (userInfo[0] != null && !userInfo[0].isEmpty()) {
            props.put("llmobs.derived.redis.username", userInfo[0]);
        }
        return props;
    }

    /** Messages about these URLs never show them: they hold a password. */
    private static URI parse(String variable, String url) {
        try {
            return new URI(url.strip());
        } catch (URISyntaxException e) {
            throw new ConfigException(variable + " is not a valid URL (" + ENCODE + ")");
        }
    }

    private static void requireHost(String variable, URI uri) {
        if (uri.getHost() == null) {
            throw new ConfigException(variable + " has no valid host and port (" + ENCODE
                    + "; a host name has letters, digits, dots and hyphens, no underscore)");
        }
    }

    private static final String ENCODE = "write special characters of the password percent-encoded, / as %2F";

    private static String queryParameter(URI uri, String name) {
        String query = uri.getRawQuery();
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            String key = decode(eq >= 0 ? pair.substring(0, eq) : pair);
            if (key.equals(name)) {
                return eq >= 0 ? decode(pair.substring(eq + 1)) : "";
            }
        }
        return null;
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

    /** Percent-decoding only: URLDecoder is made for forms and would turn the + of a base64 password into a space. */
    private static String decode(String value) {
        return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
    }
}
