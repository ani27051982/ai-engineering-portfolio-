package dev.frauddecisioning.config;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor;
import org.springframework.boot.env.EnvironmentPostProcessor;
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
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} switches on the {@code kafka} profile (application-kafka.yml reads it).</li>
 * </ul>
 * It runs before the config files are read, so the profile specific files load. Explicit
 * {@code SPRING_DATASOURCE_*} or {@code SPRING_DATA_REDIS_*} variables still win. Profile switching is turned off
 * with {@code fraud.env-profiles=false} (the unit test run does this, so exported variables do not change it).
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
            if (switchProfiles) {
                env.addActiveProfile("redis");
            }
        }
        if (StringUtils.hasText(env.getProperty("KAFKA_BOOTSTRAP_SERVERS")) && switchProfiles) {
            env.addActiveProfile("kafka");
        }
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

    /**
     * {@code postgresql://user:pass@host:5432/db?sslmode=require} to a JDBC URL plus username and password.
     * Query parameters are passed through to the JDBC URL.
     */
    public static Map<String, Object> datasourceProperties(String databaseUrl) {
        URI uri = URI.create(databaseUrl.trim());
        String scheme = uri.getScheme();
        if (!"postgresql".equals(scheme) && !"postgres".equals(scheme)) {
            throw new IllegalArgumentException("DATABASE_URL must start with postgresql://, got " + scheme + "://");
        }
        if (uri.getHost() == null) {
            throw new IllegalArgumentException("DATABASE_URL has no host");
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
     * Spring Boot 3.4 takes host, port and credentials from the URL but not the database index in its path, so the
     * index is set explicitly; without it every key would land in database 0.
     */
    public static Map<String, Object> redisProperties(String redisUrl) {
        URI uri = URI.create(redisUrl.trim());
        if (!"redis".equals(uri.getScheme()) && !"rediss".equals(uri.getScheme())) {
            throw new IllegalArgumentException("REDIS_URL must start with redis:// or rediss://, got " + uri.getScheme()
                    + "://");
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("spring.data.redis.url", redisUrl.trim());
        String path = uri.getPath();
        if (path != null && path.length() > 1) {
            try {
                props.put("spring.data.redis.database", Integer.parseInt(path.substring(1)));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("REDIS_URL database must be a number, got " + path.substring(1));
            }
        }
        return props;
    }

    /** Percent-decoding only: a literal '+' in a URL's user info is a plus sign, not a space. */
    private static String percentDecode(String value) {
        return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
    }
}
