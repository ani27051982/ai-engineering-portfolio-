package dev.akdubey.llmgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.ssl.SslAutoConfiguration;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

/**
 * Tests for Redis TLS settings: CA bundles from PEM text or file and invalid CA
 * errors.
 *
 * @author Animesh Kumar Dubey
 */
class RedisTlsTest {

    private static final Path TEST_CA = Path.of("src/test/resources/tls/test-ca.pem").toAbsolutePath();

    @Test
    void noCaMeansNoBundle() {
        assertThat(RedisTls.caProperties("rediss://:t@cache:6379/1", null)).isEmpty();
        assertThat(RedisTls.caProperties("redis://redis:6379/1", "  ")).isEmpty();
    }

    @Test
    void pemTextAndAPemFileBothBecomeTheBundle() throws Exception {
        String pem = Files.readString(TEST_CA);
        assertThat(RedisTls.caProperties("rediss://:t@10.0.0.3:6378/1", pem))
                .containsEntry("spring.data.redis.ssl.bundle", RedisTls.BUNDLE)
                .containsEntry("spring.ssl.bundle.pem.gateway-redis.truststore.certificate", pem.strip() + "\n");
        assertThat(RedisTls.caProperties("rediss://:t@10.0.0.3:6378/1", TEST_CA.toString()))
                .containsEntry("spring.ssl.bundle.pem.gateway-redis.truststore.certificate", "file:" + TEST_CA);
    }

    @Test
    void invalidCaSettingsFail() {
        assertThatThrownBy(() -> RedisTls.caProperties("redis://redis:6379/1", "/etc/ca.pem"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("REDIS_URL does not use rediss://");
        assertThatThrownBy(() -> RedisTls.caProperties("rediss://cache:6379", "/nonexistent/ca.pem"))
                .hasMessageContaining("neither PEM text nor a readable file");
        Path notPem = Path.of("pom.xml").toAbsolutePath();
        assertThatThrownBy(() -> RedisTls.caProperties("rediss://cache:6379", notPem.toString()))
                .hasMessageContaining("holds no PEM certificate");
    }

    /** The Lettuce connection factory turns TLS on and Spring Boot loads the CA into the bundle it uses. */
    @Test
    void theRedisConnectionUsesTlsAndTrustsTheCa() throws Exception {
        String pem = Files.readString(TEST_CA);
        for (String ca : new String[] {pem, TEST_CA.toString()}) {
            Map<String, Object> derived = new java.util.LinkedHashMap<>(StoreProfiles.redisProperties(
                    "rediss://:token@10.0.0.3:6378/4"));
            String[] values = Stream.concat(
                    Stream.of("spring.data.redis.host=" + derived.get("gateway.derived.redis.host"),
                            "spring.data.redis.port=" + derived.get("gateway.derived.redis.port"),
                            "spring.data.redis.database=" + derived.get("gateway.derived.redis.database"),
                            "spring.data.redis.ssl.enabled=" + derived.get("gateway.derived.redis.ssl")),
                    RedisTls.caProperties("rediss://:token@10.0.0.3:6378/4", ca).entrySet().stream()
                            .map(e -> e.getKey() + "=" + e.getValue()))
                    .toArray(String[]::new);

            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(SslAutoConfiguration.class, RedisAutoConfiguration.class))
                    .withPropertyValues(values)
                    .run(context -> {
                        LettuceConnectionFactory factory = context.getBean(LettuceConnectionFactory.class);
                        assertThat(factory.getClientConfiguration().isUseSsl()).isTrue();
                        assertThat(factory.getClientConfiguration().isVerifyPeer()).isTrue();
                        assertThat(factory.getDatabase()).isEqualTo(4);
                        assertThat(factory.getPort()).isEqualTo(6378);
                        KeyStore trust = context.getBean(SslBundles.class).getBundle(RedisTls.BUNDLE).getStores()
                                .getTrustStore();
                        assertThat(Collections.list(trust.aliases())).hasSize(1);
                        X509Certificate cert = (X509Certificate) trust.getCertificate(trust.aliases().nextElement());
                        assertThat(cert.getSubjectX500Principal().getName()).isEqualTo("CN=portfolio-test-ca");
                    });
        }
    }
}
