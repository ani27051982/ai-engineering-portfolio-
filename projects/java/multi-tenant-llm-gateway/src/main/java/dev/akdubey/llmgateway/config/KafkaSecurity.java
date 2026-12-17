package dev.akdubey.llmgateway.config;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/**
 * Kafka client security for a managed broker (MSK, Event Hubs, Google Cloud Managed Service for Apache Kafka),
 * read from the portfolio-wide variables:
 *
 * <pre>
 * KAFKA_SECURITY_PROTOCOL  PLAINTEXT (default), SSL, SASL_PLAINTEXT or SASL_SSL
 * KAFKA_SASL_MECHANISM     PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512 (required with a SASL protocol)
 * KAFKA_SASL_USERNAME      SASL user (Event Hubs: $ConnectionString)
 * KAFKA_SASL_PASSWORD      SASL password (Event Hubs: the namespace connection string)
 * KAFKA_SSL_CA_LOCATION    optional PEM file with the CA that signed the broker certificate; without it the
 *                          JVM trust store is used, which holds the public CAs of the three managed services
 * </pre>
 *
 * {@link #clientProperties()} turns them into Apache Kafka client properties ({@code security.protocol},
 * {@code sasl.mechanism}, {@code sasl.jaas.config} with {@code PlainLoginModule} or {@code ScramLoginModule},
 * {@code ssl.truststore.type=PEM} and {@code ssl.truststore.location}). They are applied as
 * {@code spring.kafka.properties.*}, which Spring Boot passes to every producer, consumer and admin client.
 * {@link #toString()} never shows the password.
 *
 * @author Animesh Kumar Dubey
 */
public final class KafkaSecurity {

    public static final List<String> PROTOCOLS = List.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    public static final List<String> MECHANISMS = List.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");

    private final String protocol;
    private final String mechanism;
    private final String username;
    private final String password;
    private final String caLocation;

    private KafkaSecurity(String protocol, String mechanism, String username, String password, String caLocation) {
        this.protocol = protocol;
        this.mechanism = mechanism;
        this.username = username;
        this.password = password;
        this.caLocation = caLocation;
    }

    /** PLAINTEXT, no SASL, no CA: the local default. */
    public static KafkaSecurity plaintext() {
        return new KafkaSecurity("PLAINTEXT", null, null, null, null);
    }

    /**
     * Reads and validates the variables. Throws {@link IllegalArgumentException} with a message that names the
     * variable at fault (never its value when that is the password).
     */
    public static KafkaSecurity fromEnvironment(Function<String, String> env) {
        String protocol = upper(env.apply("KAFKA_SECURITY_PROTOCOL"));
        if (protocol == null) {
            protocol = "PLAINTEXT";
        }
        if (!PROTOCOLS.contains(protocol)) {
            throw new IllegalArgumentException("KAFKA_SECURITY_PROTOCOL must be one of " + String.join(", ", PROTOCOLS)
                    + ", got '" + protocol + "'");
        }
        String mechanism = null;
        String username = null;
        String password = null;
        if (protocol.startsWith("SASL_")) {
            mechanism = upper(env.apply("KAFKA_SASL_MECHANISM"));
            if (mechanism == null) {
                throw new IllegalArgumentException("KAFKA_SASL_MECHANISM is required with KAFKA_SECURITY_PROTOCOL="
                        + protocol + " (one of " + String.join(", ", MECHANISMS) + ")");
            }
            if (!MECHANISMS.contains(mechanism)) {
                throw new IllegalArgumentException("KAFKA_SASL_MECHANISM must be one of " + String.join(", ", MECHANISMS)
                        + ", got '" + mechanism + "'"
                        + ("OAUTHBEARER".equals(mechanism) ? " (OAUTHBEARER needs a token provider this client does not"
                        + " ship: use SCRAM on MSK, or PLAIN with a service account key on Google Cloud)" : ""));
            }
            username = blankToNull(env.apply("KAFKA_SASL_USERNAME"));
            String rawPassword = env.apply("KAFKA_SASL_PASSWORD");
            password = rawPassword == null || rawPassword.isBlank() ? null : rawPassword;
            if (username == null || password == null) {
                throw new IllegalArgumentException(mechanism + " needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD"
                        + " (missing: " + (username == null ? "KAFKA_SASL_USERNAME" : "")
                        + (username == null && password == null ? ", " : "")
                        + (password == null ? "KAFKA_SASL_PASSWORD" : "") + ")");
            }
        }
        String caLocation = blankToNull(env.apply("KAFKA_SSL_CA_LOCATION"));
        if (caLocation != null) {
            if (!usesTls(protocol)) {
                throw new IllegalArgumentException("KAFKA_SSL_CA_LOCATION is set but KAFKA_SECURITY_PROTOCOL=" + protocol
                        + " does not use TLS (use SSL or SASL_SSL)");
            }
            if (!Files.isReadable(Path.of(caLocation))) {
                throw new IllegalArgumentException("KAFKA_SSL_CA_LOCATION=" + caLocation + " is not a readable file");
            }
        }
        return new KafkaSecurity(protocol, mechanism, username, password, caLocation);
    }

    /** Apache Kafka client properties for producers, consumers and admin clients. */
    public Map<String, String> clientProperties() {
        Map<String, String> props = new LinkedHashMap<>();
        props.put("security.protocol", protocol);
        if (mechanism != null) {
            props.put("sasl.mechanism", mechanism);
            String module = mechanism.startsWith("SCRAM-")
                    ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                    : "org.apache.kafka.common.security.plain.PlainLoginModule";
            props.put("sasl.jaas.config", module + " required username=\"" + jaasQuote(username)
                    + "\" password=\"" + jaasQuote(password) + "\";");
        }
        if (caLocation != null) {
            props.put("ssl.truststore.type", "PEM");
            props.put("ssl.truststore.location", caLocation);
        }
        return props;
    }

    /** {@link #clientProperties()} as {@code spring.kafka.properties.*}. */
    public Map<String, Object> springProperties() {
        Map<String, Object> props = new LinkedHashMap<>();
        clientProperties().forEach((k, v) -> props.put("spring.kafka.properties." + k, v));
        return props;
    }

    public String protocol() {
        return protocol;
    }

    public String mechanism() {
        return mechanism;
    }

    public String username() {
        return username;
    }

    public boolean hasPassword() {
        return password != null;
    }

    public String caLocation() {
        return caLocation;
    }

    @Override
    public String toString() {
        return "KafkaSecurity[protocol=" + protocol + ", mechanism=" + mechanism + ", username=" + username
                + ", password=" + (password == null ? "none" : "******") + ", caLocation=" + caLocation + "]";
    }

    private static boolean usesTls(String protocol) {
        return "SSL".equals(protocol) || "SASL_SSL".equals(protocol);
    }

    /** JAAS option values are double-quoted; a backslash or quote inside must be escaped. */
    private static String jaasQuote(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String upper(String value) {
        String v = blankToNull(value);
        return v == null ? null : v.toUpperCase(Locale.ROOT);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.strip();
    }
}
