package dev.akdubey.llmgateway.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Trust for a {@code rediss://} server whose certificate is signed by a private CA, such as Memorystore's
 * (delivered by Terraform as {@code REDIS_CA_CERT}). The value is the PEM text itself or the path of a PEM file.
 * It becomes a Spring Boot SSL bundle that the Redis connection uses; without it {@code rediss://} verifies the
 * server against the JVM trust store (ElastiCache, Azure Cache for Redis).
 *
 * @author Animesh Kumar Dubey
 */
public final class RedisTls {

    /** Name of the SSL bundle that holds REDIS_CA_CERT. */
    public static final String BUNDLE = "gateway-redis";

    private static final String PEM_MARKER = "-----BEGIN CERTIFICATE-----";

    private RedisTls() {
    }

    /**
     * Properties for the CA bundle, or an empty map when {@code caCert} is blank. Throws
     * {@link IllegalArgumentException} when the CA is given for a URL without TLS, or is neither PEM text nor a
     * readable PEM file.
     */
    public static Map<String, Object> caProperties(String redisUrl, String caCert) {
        if (caCert == null || caCert.isBlank()) {
            return Map.of();
        }
        if (redisUrl == null || !redisUrl.strip().startsWith("rediss://")) {
            throw new IllegalArgumentException("REDIS_CA_CERT is set but REDIS_URL does not use rediss://");
        }
        String value = caCert.strip();
        String certificate;
        if (value.contains(PEM_MARKER)) {
            certificate = value + "\n";
        } else {
            Path path = Path.of(value);
            String content;
            try {
                content = Files.readString(path, StandardCharsets.US_ASCII);
            } catch (IOException | RuntimeException e) {
                throw new IllegalArgumentException("REDIS_CA_CERT is neither PEM text nor a readable file: " + value);
            }
            if (!content.contains(PEM_MARKER)) {
                throw new IllegalArgumentException("REDIS_CA_CERT file " + value + " holds no PEM certificate");
            }
            certificate = "file:" + path.toAbsolutePath();
        }
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("spring.ssl.bundle.pem." + BUNDLE + ".truststore.certificate", certificate);
        props.put("spring.data.redis.ssl.bundle", BUNDLE);
        return props;
    }
}
