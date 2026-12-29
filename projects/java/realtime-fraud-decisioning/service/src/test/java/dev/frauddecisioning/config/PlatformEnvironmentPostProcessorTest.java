package dev.frauddecisioning.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.postgresql.Driver;
import org.postgresql.PGProperty;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

/**
 * Tests that platform variables for the database, Redis and Kafka become Spring
 * properties and profiles.
 *
 * @author Animesh Kumar Dubey
 */
class PlatformEnvironmentPostProcessorTest {

    /** The surefire run sets fraud.env-profiles=false as a system property; these maps take precedence over it. */
    private static StandardEnvironment env(Map<String, Object> vars) {
        StandardEnvironment env = new StandardEnvironment();
        // Only the variables under test: the real environment (CI sets DATABASE_URL, REDIS_URL, ...) stays out.
        env.getPropertySources().remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        Map<String, Object> withDefault = new java.util.HashMap<>(vars);
        withDefault.putIfAbsent("fraud.env-profiles", "true");
        env.getPropertySources().addFirst(new MapPropertySource("test-vars", withDefault));
        return env;
    }

    @Test
    void databaseUrlBecomesJdbcPropertiesWithDecodedCredentials() {
        Map<String, Object> props = PlatformEnvironmentPostProcessor.datasourceProperties(
                "postgresql://fraud%40svc:p+ss%3Aword@db.internal:6543/fraud?sslmode=require");

        assertThat(props).containsEntry("spring.datasource.url",
                        "jdbc:postgresql://db.internal:6543/fraud?sslmode=require")
                .containsEntry("spring.datasource.username", "fraud@svc")
                .containsEntry("spring.datasource.password", "p+ss:word");
        assertThat(PlatformEnvironmentPostProcessor.datasourceProperties("postgres://localhost/fraud"))
                .containsOnly(Map.entry("spring.datasource.url", "jdbc:postgresql://localhost/fraud"));
        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.datasourceProperties("mysql://localhost/x"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void connectionVariablesSwitchOnTheirProfiles() {
        StandardEnvironment env = env(Map.of(
                "DATABASE_URL", "postgresql://u:p@localhost:5432/fraud",
                "REDIS_URL", "redis://localhost:6379/2",
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));

        new PlatformEnvironmentPostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getActiveProfiles()).containsExactly("postgres", "redis", "kafka");
        assertThat(env.getProperty("spring.datasource.url")).isEqualTo("jdbc:postgresql://localhost:5432/fraud");
        assertThat(env.getProperty("spring.datasource.password")).isEqualTo("p");
        assertThat(env.getProperty("spring.data.redis.url")).isEqualTo("redis://localhost:6379/2");
        assertThat(env.getProperty("spring.data.redis.database")).isEqualTo("2");
    }

    @Test
    void theDatabaseIndexOfRedisUrlReachesTheConnectionFactory() {
        String[] properties = PlatformEnvironmentPostProcessor.redisProperties("redis://localhost:6379/2").entrySet()
                .stream().map(e -> e.getKey() + "=" + e.getValue()).toArray(String[]::new);

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataRedisAutoConfiguration.class))
                .withPropertyValues(properties)
                .run(context -> assertThat(context.getBean(LettuceConnectionFactory.class).getDatabase()).isEqualTo(2));
        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.redisProperties("redis://localhost:6379/two"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nothingChangesWithoutVariablesAndProfilesStayOffWhenDisabled() {
        StandardEnvironment empty = env(Map.of());
        new PlatformEnvironmentPostProcessor().postProcessEnvironment(empty, new SpringApplication());
        assertThat(empty.getActiveProfiles()).isEmpty();
        assertThat(empty.getProperty("spring.datasource.url")).isNull();

        StandardEnvironment disabled = env(Map.of("DATABASE_URL", "postgresql://localhost/fraud",
                "fraud.env-profiles", "false"));
        new PlatformEnvironmentPostProcessor().postProcessEnvironment(disabled, new SpringApplication());
        assertThat(disabled.getActiveProfiles()).isEmpty();
        assertThat(disabled.getProperty("spring.datasource.url")).isEqualTo("jdbc:postgresql://localhost/fraud");
    }

    /** The DATABASE_URL Terraform writes into the runtime secret, on every cloud. */
    @Test
    void terraformDatabaseUrlKeepsSslmodeAndPgJdbcReadsIt() {
        Map<String, Object> props = PlatformEnvironmentPostProcessor.datasourceProperties(
                "postgresql://realtime_fraud_decisioning_app:Ab-_9xYz@fraud-db.postgres.database.azure.com:5432/"
                        + "realtime_fraud_decisioning?sslmode=require");
        String jdbc = (String) props.get("spring.datasource.url");
        assertThat(jdbc).isEqualTo("jdbc:postgresql://fraud-db.postgres.database.azure.com:5432/"
                + "realtime_fraud_decisioning?sslmode=require");
        assertThat(props).containsEntry("spring.datasource.username", "realtime_fraud_decisioning_app")
                .containsEntry("spring.datasource.password", "Ab-_9xYz");

        Properties parsed = Driver.parseURL(jdbc, new Properties());
        assertThat(parsed).isNotNull();
        assertThat(PGProperty.SSL_MODE.getOrDefault(parsed)).isEqualTo("require");
        assertThat(PGProperty.PG_DBNAME.getOrDefault(parsed)).isEqualTo("realtime_fraud_decisioning");

        String verify = (String) PlatformEnvironmentPostProcessor.datasourceProperties(
                "postgresql://u:p@10.20.0.5:5432/fraud?sslmode=verify-full&sslrootcert=/etc/ssl/ca.pem")
                .get("spring.datasource.url");
        Properties verifyParsed = Driver.parseURL(verify, new Properties());
        assertThat(PGProperty.SSL_MODE.getOrDefault(verifyParsed)).isEqualTo("verify-full");
        assertThat(PGProperty.SSL_ROOT_CERT.getOrDefault(verifyParsed)).isEqualTo("/etc/ssl/ca.pem");

        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.datasourceProperties(
                "postgresql://u:p@db:5432/fraud?sslmode=required"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sslmode must be one of disable, allow, prefer, require, verify-ca, verify-full");
    }

    @Test
    void redissTurnsOnTlsForTheConnectionFactory() {
        Map<String, Object> props = PlatformEnvironmentPostProcessor.redisProperties("rediss://:token@cache.internal:6380/3");
        assertThat(props).containsEntry("spring.data.redis.ssl.enabled", true)
                .containsEntry("spring.data.redis.database", 3);
        assertThat(PlatformEnvironmentPostProcessor.redisProperties("redis://localhost:6379/2"))
                .doesNotContainKey("spring.data.redis.ssl.enabled");

        String[] values = props.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).toArray(String[]::new);
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataRedisAutoConfiguration.class))
                .withPropertyValues(values)
                .run(context -> {
                    LettuceConnectionFactory factory = context.getBean(LettuceConnectionFactory.class);
                    assertThat(factory.getClientConfiguration().isUseSsl()).isTrue();
                    assertThat(factory.getClientConfiguration().isVerifyPeer()).isTrue();
                    assertThat(factory.getHostName()).isEqualTo("cache.internal");
                    assertThat(factory.getPort()).isEqualTo(6380);
                    assertThat(factory.getDatabase()).isEqualTo(3);
                });
    }

    @Test
    void kafkaSecurityAndRedisCaReachTheEnvironment() {
        StandardEnvironment env = env(Map.of(
                "REDIS_URL", "rediss://:token@10.0.0.3:6378/4",
                "REDIS_CA_CERT", "src/test/resources/tls/test-ca.pem",
                "KAFKA_BOOTSTRAP_SERVERS", "ns.servicebus.windows.net:9093",
                "KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "PLAIN",
                "KAFKA_SASL_USERNAME", "$ConnectionString",
                "KAFKA_SASL_PASSWORD", "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKey=k=",
                "KAFKA_REPLICATION_FACTOR", "3",
                "KAFKA_CREATE_TOPICS", "false"));
        new PlatformEnvironmentPostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getActiveProfiles()).containsExactly("redis", "kafka");
        assertThat(env.getProperty("spring.data.redis.ssl.bundle")).isEqualTo(RedisTls.BUNDLE);
        assertThat(env.getProperty("spring.ssl.bundle.pem.fraud-redis.truststore.certificate")).startsWith("file:/");
        assertThat(env.getProperty("spring.kafka.properties.security.protocol")).isEqualTo("SASL_SSL");
        assertThat(env.getProperty("spring.kafka.properties.sasl.mechanism")).isEqualTo("PLAIN");
        assertThat(env.getProperty("spring.kafka.properties.sasl.jaas.config"))
                .startsWith("org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$ConnectionString\"");

        StandardEnvironment local = env(Map.of("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        new PlatformEnvironmentPostProcessor().postProcessEnvironment(local, new SpringApplication());
        assertThat(local.getProperty("spring.kafka.properties.security.protocol")).isEqualTo("PLAINTEXT");
        assertThat(local.getProperty("spring.kafka.properties.sasl.jaas.config")).isNull();
    }

    @Test
    void aUrlThatCannotBeParsedIsNamedWithoutShowingThePassword() {
        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.datasourceProperties("postgresql://u:p^w@db/f"))
                .hasMessageStartingWith("DATABASE_URL is not a valid URL").hasNoCause()
                .message().doesNotContain("p^w");
        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.redisProperties("redis://:p{w@redis:6379/2"))
                .hasMessageStartingWith("REDIS_URL is not a valid URL").hasNoCause()
                .message().doesNotContain("p{w");
        // An unescaped slash ends the host early, so the rest of the password lands in the path.
        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.redisProperties("redis://:p/word@redis:6379/2"))
                .hasMessageStartingWith("REDIS_URL database must be a number")
                .message().doesNotContain("word@");
    }

    @Test
    void invalidKafkaOrRedisSettingsStopTheStartup() {
        assertThatThrownBy(() -> new PlatformEnvironmentPostProcessor().postProcessEnvironment(env(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092", "KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512", "KAFKA_SASL_USERNAME", "u")), new SpringApplication()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing: KAFKA_SASL_PASSWORD");
        assertThatThrownBy(() -> new PlatformEnvironmentPostProcessor().postProcessEnvironment(env(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092", "KAFKA_REPLICATION_FACTOR", "0")), new SpringApplication()))
                .hasMessageContaining("KAFKA_REPLICATION_FACTOR must be a positive whole number");
        assertThatThrownBy(() -> new PlatformEnvironmentPostProcessor().postProcessEnvironment(env(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092", "KAFKA_CREATE_TOPICS", "maybe")), new SpringApplication()))
                .hasMessageContaining("KAFKA_CREATE_TOPICS must be true or false");
        assertThatThrownBy(() -> new PlatformEnvironmentPostProcessor().postProcessEnvironment(env(Map.of(
                "REDIS_URL", "redis://redis:6379/2", "REDIS_CA_CERT", "src/test/resources/tls/test-ca.pem")),
                new SpringApplication()))
                .hasMessageContaining("REDIS_URL does not use rediss://");
    }

    private static StandardEnvironment started(Map<String, Object> variables) {
        StandardEnvironment env = env(variables);
        new PlatformEnvironmentPostProcessor().postProcessEnvironment(env, new SpringApplication());
        return env;
    }

    @Test
    void withoutSignInTheServiceAnswersToThisComputerOnly() {
        assertThat(started(Map.of()).getProperty("server.address")).isEqualTo("127.0.0.1");
        assertThat(started(Map.of("server.address", "localhost")).getProperty("server.address")).isEqualTo("localhost");
        assertThatThrownBy(() -> started(Map.of("server.address", "0.0.0.0")))
                .hasMessageContaining("SERVER_ADDRESS must not be 0.0.0.0");
        assertThat(started(Map.of("OIDC_ISSUER_URI", "https://id.example/realms/x", "OIDC_AUDIENCE", "ledger"))
                .getProperty("server.address")).isNull();
    }

    @Test
    void halfASignInStopsTheStartup() {
        assertThatThrownBy(() -> started(Map.of("OIDC_ISSUER_URI", "https://id.example/realms/x")))
                .hasMessageContaining("both OIDC_ISSUER_URI and OIDC_AUDIENCE");
        assertThatThrownBy(() -> started(Map.of("OIDC_AUDIENCE", "ledger")))
                .hasMessageContaining("both OIDC_ISSUER_URI and OIDC_AUDIENCE");
        assertThatThrownBy(() -> started(Map.of("OIDC_ISSUER_URI", "http://id.example/realms/x", "OIDC_AUDIENCE", "l")))
                .hasMessageContaining("must start with https");
        for (String address : new String[] {"id.example", "ftp://id.example", "http:// x"}) {
            assertThatThrownBy(() -> started(Map.of("OIDC_ISSUER_URI", address, "OIDC_AUDIENCE", "l")))
                    .hasMessageContaining("OIDC_ISSUER_URI must be an http or https address");
        }
        assertThatThrownBy(() -> started(Map.of("OIDC_ISSUER_URI", "https://id.example", "OIDC_AUDIENCE", "l",
                "OIDC_JWKS_URI", "keycloak:8080/certs"))).hasMessageContaining("OIDC_JWKS_URI");
    }
}
