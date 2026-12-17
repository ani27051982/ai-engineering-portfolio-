package dev.frauddecisioning.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Tests for Kafka security settings from environment variables: plaintext,
 * SCRAM, Event Hubs and CA files.
 *
 * @author Animesh Kumar Dubey
 */
class KafkaSecurityTest {

    private static final String TEST_CA = Path.of("src/test/resources/tls/test-ca.pem").toAbsolutePath().toString();
    private static final String SECRET = "s3cret-\"quoted\"-back\\slash";

    private static KafkaSecurity parse(Map<String, String> env) {
        return KafkaSecurity.fromEnvironment(env::get);
    }

    @Test
    void unsetVariablesMeanPlaintext() {
        KafkaSecurity security = parse(Map.of());
        assertThat(security.clientProperties()).containsExactly(Map.entry("security.protocol", "PLAINTEXT"));
        assertThat(security.springProperties())
                .containsExactly(Map.entry("spring.kafka.properties.security.protocol", "PLAINTEXT"));
    }

    @Test
    void mskScramOverTlsBuildsAScramJaasConfig() {
        KafkaSecurity security = parse(Map.of(
                "KAFKA_SECURITY_PROTOCOL", "sasl_ssl",
                "KAFKA_SASL_MECHANISM", "scram-sha-512",
                "KAFKA_SASL_USERNAME", "realtime_fraud_decisioning",
                "KAFKA_SASL_PASSWORD", "pw-123_abc"));

        assertThat(security.clientProperties())
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                .containsEntry("sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required"
                        + " username=\"realtime_fraud_decisioning\" password=\"pw-123_abc\";")
                .doesNotContainKey("ssl.truststore.location");
        assertThat(security.toString()).doesNotContain("pw-123_abc").contains("password=******");
    }

    @Test
    void eventHubsPlainKeepsTheConnectionStringIntactAndEscapesQuotes() {
        String connection = "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=app;SharedAccessKey=abc=";
        KafkaSecurity security = parse(Map.of(
                "KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "PLAIN",
                "KAFKA_SASL_USERNAME", "$ConnectionString",
                "KAFKA_SASL_PASSWORD", connection));
        assertThat(security.clientProperties().get("sasl.jaas.config"))
                .isEqualTo("org.apache.kafka.common.security.plain.PlainLoginModule required"
                        + " username=\"$ConnectionString\" password=\"" + connection + "\";");

        KafkaSecurity quoted = parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT",
                "KAFKA_SASL_MECHANISM", "SCRAM-SHA-256", "KAFKA_SASL_USERNAME", "u", "KAFKA_SASL_PASSWORD", SECRET));
        assertThat(quoted.clientProperties().get("sasl.jaas.config"))
                .endsWith("password=\"s3cret-\\\"quoted\\\"-back\\\\slash\";");
    }

    @Test
    void aCaFileBecomesAPemTrustStore() {
        KafkaSecurity security = parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SSL", "KAFKA_SSL_CA_LOCATION", TEST_CA));
        assertThat(security.clientProperties())
                .containsEntry("security.protocol", "SSL")
                .containsEntry("ssl.truststore.type", "PEM")
                .containsEntry("ssl.truststore.location", TEST_CA)
                .doesNotContainKey("sasl.mechanism");
    }

    @Test
    void invalidSettingsFailWithTheVariableNameAndNeverThePassword() {
        assertThatThrownBy(() -> parse(Map.of("KAFKA_SECURITY_PROTOCOL", "TLS")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("KAFKA_SECURITY_PROTOCOL must be one of PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL");
        assertThatThrownBy(() -> parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")))
                .hasMessageContaining("KAFKA_SASL_MECHANISM is required");
        assertThatThrownBy(() -> parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "OAUTHBEARER")))
                .hasMessageContaining("KAFKA_SASL_MECHANISM must be one of PLAIN, SCRAM-SHA-256, SCRAM-SHA-512")
                .hasMessageContaining("OAUTHBEARER needs a token provider");
        assertThatThrownBy(() -> parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "PLAIN", "KAFKA_SASL_PASSWORD", SECRET)))
                .hasMessageContaining("PLAIN needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
                .hasMessageContaining("missing: KAFKA_SASL_USERNAME")
                .hasMessageNotContaining("s3cret");
        assertThatThrownBy(() -> parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512", "KAFKA_SASL_USERNAME", "u")))
                .hasMessageContaining("missing: KAFKA_SASL_PASSWORD");
        assertThatThrownBy(() -> parse(Map.of("KAFKA_SSL_CA_LOCATION", TEST_CA)))
                .hasMessageContaining("KAFKA_SSL_CA_LOCATION is set but KAFKA_SECURITY_PROTOCOL=PLAINTEXT");
        assertThatThrownBy(() -> parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SSL",
                "KAFKA_SSL_CA_LOCATION", "/nonexistent/ca.pem")))
                .hasMessageContaining("KAFKA_SSL_CA_LOCATION=/nonexistent/ca.pem is not a readable file");
    }

    /** Spring Boot hands spring.kafka.properties.* to the producer, consumer and admin factories alike. */
    @Test
    void springBootPassesTheSettingsToEveryClient() {
        Map<String, Object> props = parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512", "KAFKA_SASL_USERNAME", "u", "KAFKA_SASL_PASSWORD", "p",
                "KAFKA_SSL_CA_LOCATION", TEST_CA)).springProperties();
        String[] values = props.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).toArray(String[]::new);

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withPropertyValues(values)
                .run(context -> {
                    Map<String, Object> producer =
                            context.getBean(DefaultKafkaProducerFactory.class).getConfigurationProperties();
                    Map<String, Object> consumer =
                            context.getBean(DefaultKafkaConsumerFactory.class).getConfigurationProperties();
                    Map<String, Object> admin = context.getBean(KafkaAdmin.class).getConfigurationProperties();
                    for (Map<String, Object> config : java.util.List.of(producer, consumer, admin)) {
                        assertThat(config).containsEntry("security.protocol", "SASL_SSL")
                                .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                                .containsEntry("ssl.truststore.type", "PEM")
                                .containsEntry("ssl.truststore.location", TEST_CA)
                                .containsKey("sasl.jaas.config");
                    }
                });
    }

    /**
     * The Kafka clients themselves accept the settings: the JAAS line parses, the login module loads and the PEM
     * trust store is read when the clients are built (no broker is contacted).
     */
    @Test
    void kafkaClientsAcceptTheGeneratedConfiguration() {
        for (String mechanism : new String[] {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}) {
            Map<String, Object> config = new HashMap<>(parse(Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                    "KAFKA_SASL_MECHANISM", mechanism, "KAFKA_SASL_USERNAME", "$ConnectionString",
                    "KAFKA_SASL_PASSWORD", SECRET, "KAFKA_SSL_CA_LOCATION", TEST_CA)).clientProperties());
            config.put("bootstrap.servers", "127.0.0.1:1");
            config.put("client.id", "kafka-security-test");

            try (var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
                producer.close(Duration.ZERO);
            }
            Map<String, Object> consumerConfig = new HashMap<>(config);
            consumerConfig.put("group.id", "kafka-security-test");
            try (var consumer = new KafkaConsumer<>(consumerConfig, new StringDeserializer(), new StringDeserializer())) {
                consumer.close(Duration.ZERO);
            }
            try (Admin admin = Admin.create(config)) {
                admin.close(Duration.ZERO);
            }
        }
    }
}
