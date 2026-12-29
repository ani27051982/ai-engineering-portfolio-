package dev.frauddecisioning.config;

import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.util.StringUtils;

/**
 * Maps the portfolio-wide connection variables onto Spring properties and switches on the matching profiles:
 * <ul>
 *   <li>{@code DATABASE_URL=postgresql://user:pass@host:5432/db} sets {@code spring.datasource.*} and the
 *       {@code postgres} profile;</li>
 *   <li>{@code REDIS_URL=redis://host:6379/N} sets {@code spring.data.redis.url}, the database index N and the
 *   {@code redis} profile;</li>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} switches on the {@code kafka} profile (application-kafka.yml reads it);</li>
 *   <li>{@code KAFKA_SECURITY_PROTOCOL}, {@code KAFKA_SASL_*} and {@code KAFKA_SSL_CA_LOCATION} become
 *       {@code spring.kafka.properties.*} for every producer, consumer and admin client (see {@link KafkaSecurity});
 *       {@code rediss://} turns TLS on and {@code REDIS_CA_CERT} adds a private CA (see {@link RedisTls});</li>
 *   <li>{@code OIDC_ISSUER_URI} and {@code OIDC_AUDIENCE} switch sign-in on (see {@link #openDoors}).</li>
 * </ul>
 * Invalid values stop the startup with a message that names the variable.
 * It runs before the config files are read, so the profile specific files load. Explicit
 * {@code SPRING_DATASOURCE_*} or {@code SPRING_DATA_REDIS_*} variables still win. Profile switching is turned off
 * with {@code fraud.env-profiles=false} (the unit test run does this, so exported variables do not change it).
 *
 * @author Animesh Kumar Dubey
 */
public class PlatformEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    static final String SOURCE_NAME = "fraudPlatformEnvironment";

    @Override
    public int getOrder() {
        return ConfigDataEnvironmentPostProcessor.ORDER - 1;
    }

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment env, SpringApplication application) {
        Map<String, Object> props = new LinkedHashMap<>();
        boolean switchProfiles = !"false".equalsIgnoreCase(env.getProperty("fraud.env-profiles", "true"));

        String databaseUrl = env.getProperty("DATABASE_URL");
        if (StringUtils.hasText(databaseUrl)) {
            props.putAll(datasourceProperties(databaseUrl));
            if (switchProfiles) {
                env.addActiveProfile("postgres");
            }
        }
        String redisUrl = env.getProperty("REDIS_URL");
        if (StringUtils.hasText(redisUrl)) {
            props.putAll(redisProperties(redisUrl));
            props.putAll(RedisTls.caProperties(redisUrl, env.getProperty("REDIS_CA_CERT")));
            if (switchProfiles) {
                env.addActiveProfile("redis");
            }
        }
        String kafka = env.getProperty("KAFKA_BOOTSTRAP_SERVERS");
        if (StringUtils.hasText(kafka)) {
            // Validated only when Kafka is on; a broken setting then fails at startup with a clear message.
            props.putAll(KafkaSecurity.fromEnvironment(env::getProperty).springProperties());
            validateKafkaTopicSettings(env);
            if (switchProfiles) {
                env.addActiveProfile("kafka");
            }
        }
        props.putAll(openDoors(env));
        if (!props.isEmpty()) {
            var sources = env.getPropertySources();
            MapPropertySource source = new MapPropertySource(SOURCE_NAME, props);
            if (sources.contains(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME)) {
                sources.addAfter(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, source);
            } else {
                sources.addLast(source);
            }
        }
    }

    private static final Set<String> OWN_COMPUTER = Set.of("localhost", "127.0.0.1", "[::1]", "::1");

    /**
     * Checks the sign-in settings. Without them everybody may do everything, so the service then answers to its own
     * computer only. (That it refuses a real database is up to SecurityConfig.)
     */
    static Map<String, Object> openDoors(ConfigurableEnvironment env) {
        String issuer = env.getProperty("OIDC_ISSUER_URI", "").strip();
        String audience = env.getProperty("OIDC_AUDIENCE", "").strip();
        if (issuer.isEmpty() != audience.isEmpty()) {
            throw new IllegalArgumentException("sign-in needs both OIDC_ISSUER_URI and OIDC_AUDIENCE");
        }
        if (!issuer.isEmpty()) {
            URI uri = httpAddress("OIDC_ISSUER_URI", issuer);
            if (!uri.getScheme().equals("https") && !OWN_COMPUTER.contains(uri.getHost())) {
                throw new IllegalArgumentException(
                        "OIDC_ISSUER_URI must start with https, except on your own computer");
            }
            httpAddress("OIDC_JWKS_URI", env.getProperty("OIDC_JWKS_URI", issuer).strip());
            return Map.of();
        }
        String address = env.getProperty("server.address", "127.0.0.1").strip();
        if (!OWN_COMPUTER.contains(address)) {
            throw new IllegalArgumentException("without sign-in the service answers to this computer only:"
                    + " SERVER_ADDRESS must not be " + address);
        }
        return Map.of("server.address", address);
    }

    private static URI httpAddress(String variable, String value) {
        URI uri = null;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException e) {
            // the message below names the variable
        }
        if (uri == null || uri.getHost() == null || !("https".equals(uri.getScheme()) || "http".equals(uri.getScheme()))) {
            throw new IllegalArgumentException(variable + " must be an http or https address, got '" + value + "'");
        }
        return uri;
    }

    /**
     * {@code KAFKA_REPLICATION_FACTOR} (default 1) and {@code KAFKA_CREATE_TOPICS} (default true) are read by
     * application-kafka.yml; checked here so a typo fails at startup with the variable's name.
     */
    static void validateKafkaTopicSettings(ConfigurableEnvironment env) {
        String replication = env.getProperty("KAFKA_REPLICATION_FACTOR");
        if (StringUtils.hasText(replication)) {
            int value;
            try {
                value = Integer.parseInt(replication.strip());
            } catch (NumberFormatException e) {
                value = 0;
            }
            if (value < 1 || value > Short.MAX_VALUE) {
                throw new IllegalArgumentException("KAFKA_REPLICATION_FACTOR must be a positive whole number, got '"
                        + replication + "'");
            }
        }
        String create = env.getProperty("KAFKA_CREATE_TOPICS");
        if (StringUtils.hasText(create) && !List.of("true", "false").contains(create.strip().toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("KAFKA_CREATE_TOPICS must be true or false, got '" + create + "'");
        }
    }

    /** The libpq sslmode values, which pgJDBC accepts with the same meaning. */
    static final List<String> SSL_MODES = List.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full");

    /**
     * {@code postgresql://user:pass@host:5432/db?sslmode=require} (the form Terraform writes into the runtime
     * secret) to a JDBC URL plus username and password. Query parameters, {@code sslmode} included, are passed
     * through to the JDBC URL: pgJDBC encrypts with {@code require} without checking the server certificate, and
     * checks it against {@code sslrootcert} with {@code verify-ca} or {@code verify-full}. Without {@code sslmode}
     * pgJDBC uses {@code prefer}.
     */
    public static Map<String, Object> datasourceProperties(String databaseUrl) {
        URI uri = parse("DATABASE_URL", databaseUrl);
        String scheme = uri.getScheme();
        if (!"postgresql".equals(scheme) && !"postgres".equals(scheme)) {
            throw new IllegalArgumentException("DATABASE_URL must start with postgresql://, got " + scheme + "://");
        }
        if (uri.getHost() == null) {
            throw new IllegalArgumentException("DATABASE_URL has no host");
        }
        String sslMode = queryParameter(uri, "sslmode");
        if (sslMode != null && !SSL_MODES.contains(sslMode)) {
            throw new IllegalArgumentException("DATABASE_URL sslmode must be one of " + String.join(", ", SSL_MODES)
                    + ", got '" + sslMode + "'");
        }
        StringBuilder jdbc = new StringBuilder("jdbc:postgresql://").append(uri.getHost());
        if (uri.getPort() > 0) {
            jdbc.append(':').append(uri.getPort());
        }
        jdbc.append(uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath());
        if (uri.getRawQuery() != null) {
            jdbc.append('?').append(uri.getRawQuery());
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("spring.datasource.url", jdbc.toString());
        String userInfo = uri.getRawUserInfo();
        if (userInfo != null) {
            int colon = userInfo.indexOf(':');
            String user = colon < 0 ? userInfo : userInfo.substring(0, colon);
            props.put("spring.datasource.username", percentDecode(user));
            if (colon >= 0) {
                props.put("spring.datasource.password", percentDecode(userInfo.substring(colon + 1)));
            }
        }
        return props;
    }

    /**
     * {@code redis://[user:pass@]host:6379/N} to {@code spring.data.redis.url} plus {@code spring.data.redis.database}.
     * The database index is set explicitly, so a path that is no number stops the startup with a clear message.
     */
    public static Map<String, Object> redisProperties(String redisUrl) {
        URI uri = parse("REDIS_URL", redisUrl);
        if (!"redis".equals(uri.getScheme()) && !"rediss".equals(uri.getScheme())) {
            throw new IllegalArgumentException("REDIS_URL must start with redis:// or rediss://, got " + uri.getScheme()
                    + "://");
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("spring.data.redis.url", redisUrl.trim());
        if ("rediss".equals(uri.getScheme())) {
            // TLS, verified against the JVM trust store unless REDIS_CA_CERT adds a CA (RedisTls).
            props.put("spring.data.redis.ssl.enabled", true);
        }
        String path = uri.getPath();
        if (path != null && path.length() > 1) {
            try {
                props.put("spring.data.redis.database", Integer.parseInt(path.substring(1)));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("REDIS_URL database must be a number "
                        + "(percent-encode special characters in the password)");
            }
        }
        return props;
    }

    /** The JDK's message quotes the whole URL, password included, so it is replaced and not kept as the cause. */
    private static URI parse(String variable, String url) {
        try {
            return new URI(url.trim());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(variable + " is not a valid URL (percent-encode special characters in "
                    + "the password)");
        }
    }

    private static String queryParameter(URI uri, String name) {
        String query = uri.getRawQuery();
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (percentDecode(eq >= 0 ? pair.substring(0, eq) : pair).equals(name)) {
                return eq >= 0 ? percentDecode(pair.substring(eq + 1)) : "";
            }
        }
        return null;
    }

    /** Percent-decoding only: a literal '+' in a URL's user info is a plus sign, not a space. */
    private static String percentDecode(String value) {
        return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
    }
}
