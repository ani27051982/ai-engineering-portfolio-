package dev.akdubey.llmgateway.config;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.llmgateway.tenant.TenantSeeder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.convert.DurationStyle;
import org.yaml.snakeyaml.Yaml;

/**
 * Settings of the compose file, the manifests and the console's nginx that have to agree with the
 * application's own.
 *
 * @author Animesh Kumar Dubey
 */
class DeploymentFilesTest {

    @SuppressWarnings("unchecked")
    private static <T> T at(Object yaml, Object... path) {
        Object node = yaml;
        for (Object step : path) {
            node = step instanceof Integer i ? ((List<Object>) node).get(i) : ((Map<Object, Object>) node).get(step);
        }
        return (T) node;
    }

    private static Object yaml(String file) throws Exception {
        return new Yaml().loadAll(Files.readString(Path.of(file))).iterator().next();
    }

    @Test
    void containersGetMoreTimeThanTheShutdownStepsTogether() throws Exception {
        Object app = yaml("src/main/resources/application.yml");
        Object kafka = yaml("src/main/resources/application-kafka.yml");
        Duration steps = DurationStyle.detectAndParse(at(app, "spring", "lifecycle", "timeout-per-shutdown-phase"))
                .plus(DurationStyle.detectAndParse(at(app, "gateway", "usage-events", "shutdown-timeout")))
                .plusMillis(DeploymentFilesTest.<Integer>at(kafka, "spring", "kafka", "producer", "properties",
                        "delivery.timeout.ms"));

        Object api = yaml("k8s/base/api-deployment.yaml");
        assertThat(Duration.ofSeconds(DeploymentFilesTest.<Integer>at(api, "spec", "template", "spec",
                "terminationGracePeriodSeconds"))).isGreaterThan(steps);
        assertThat(DurationStyle.detectAndParse(at(yaml("docker-compose.yml"), "services", "gateway",
                "stop_grace_period"))).isGreaterThan(steps);
    }

    @Test
    void composePassesTheTenantKeysToBothServicesThatSeedTheTenants() throws Exception {
        Object compose = yaml("docker-compose.yml");
        for (String service : List.of("gateway", "billing")) {
            Map<String, Object> env = at(compose, "services", service, "environment");
            assertThat(env).as(service).containsEntry("ALPHA_API_KEY", "${ALPHA_API_KEY:-alpha-local-key}")
                    .containsEntry("BETA_API_KEY", "${BETA_API_KEY:-beta-local-key}");
        }
    }

    /** The seeder treats exactly the keys that a start without the variables falls back to as demo keys. */
    @Test
    void demoKeysOfTheSeederAreTheDefaultsOfTheConfiguration() throws Exception {
        List<Map<String, Object>> tenants = at(yaml("src/main/resources/application.yml"), "gateway", "tenants");
        assertThat(tenants).extracting(t -> ((String) t.get("api-key")).replaceAll("^\\$\\{\\w+:(.*)}$", "$1"))
                .containsExactlyInAnyOrderElementsOf(TenantSeeder.DEMO_KEYS);
    }

    @Test
    void eventHubsGetsACompressionItAccepts() throws Exception {
        List<String> literals = at(yaml("k8s/overlays/azure/kustomization.yaml"), "configMapGenerator", 0, "literals");
        assertThat(literals).contains("KAFKA_COMPRESSION_TYPE=gzip");
        assertThat((String) at(yaml("src/main/resources/application-kafka.yml"), "spring", "kafka", "producer",
                "compression-type")).isEqualTo("${KAFKA_COMPRESSION_TYPE:lz4}");
    }

    @Test
    void gkeIngressNamesItsClassInTheAnnotation() throws Exception {
        Object ingress = yaml("k8s/overlays/gcp/ingress.yaml");
        Map<String, Object> annotations = at(ingress, "metadata", "annotations");
        assertThat(annotations).containsEntry("kubernetes.io/ingress.class", "gce");
        Map<String, Object> spec = at(ingress, "spec");
        assertThat(spec).doesNotContainKey("ingressClassName");
    }

    @Test
    void consoleProxiesOnlyTheKeyedApi() throws Exception {
        String nginx = Files.readString(Path.of("frontend/nginx/default.conf.template"));
        assertThat(nginx.lines().filter(l -> l.contains("proxy_pass")).map(String::strip).toList())
                .containsExactly("proxy_pass ${API_UPSTREAM}/v1/;");
        assertThat(nginx).contains("location /api/v1/ {").containsPattern("location /api/ \\{\\s+return 404;");
    }
}
