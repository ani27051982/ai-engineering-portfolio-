package dev.akdubey.llmobs.cli;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

/**
 * The command line pointed at a running collector (this application on a random port): the offline run sends
 * its spans through the SDK exporter and stores the report with POST /v1/offline/runs, the demo replays the day
 * and drives the alert evaluation minute by minute, and an HTTP error from the collector exits with 2.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "llmobs.api-keys=key-cli",
        "llmobs.ingest-rate-per-second=100000",
        "llmobs.ingest-burst=100000",
        "llmobs.alerts-enabled=false",
        "llmobs.online-evals-async=false"})
@AutoConfigureObservability
class CliAgainstCollectorTest {

    @LocalServerPort
    int port;

    @TempDir
    Path dir;

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();
    private final ObjectMapper json = new ObjectMapper();

    private int run(String... args) {
        return Cli.run(args, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
    }

    private String collector() {
        return "http://localhost:" + port + "/";
    }

    private JsonNode get(String path) throws Exception {
        HttpResponse<String> r = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(r.statusCode()).isEqualTo(200);
        return json.readTree(r.body());
    }

    @Test
    void offlineRunIsExportedAndStoredOnTheCollector() throws Exception {
        Path report = dir.resolve("nested/pro.json");
        int code = run("evals", "run", "--variant", "pro", "--collector", collector(), "--api-key", "key-cli",
                "--out", report.toString(), "--verbose");

        assertThat(code).as(err.toString(StandardCharsets.UTF_8)).isZero();
        String runId = json.readTree(Files.readString(report)).path("run_id").asText();
        assertThat(runId).isEqualTo("offline-pro");
        assertThat(get("/v1/offline/runs/" + runId).toString()).contains("offline-pro");
        assertThat(get("/v1/offline/runs").toString()).contains("offline-pro");
    }

    @Test
    void demoReplaysTheDayAgainstTheCollector() throws Exception {
        Path report = dir.resolve("demo.json");
        int code = run("demo", "--collector", collector(), "--api-key", "key-cli", "--out", report.toString());

        assertThat(code).as(err.toString(StandardCharsets.UTF_8)).isZero();
        JsonNode r = json.readTree(Files.readString(report));
        assertThat(r.path("scenario").asText()).isEqualTo("demo-day");
        assertThat(r.path("requests").asInt()).isPositive();
        assertThat(r.path("spans").asInt()).isGreaterThan(r.path("requests").asInt());
        assertThat(r.path("exporter").path("sent").asLong()).isEqualTo(r.path("spans").asLong());
        assertThat(r.path("exporter").path("dropped").asLong()).isZero();
        assertThat(r.path("alert_timeline").isArray()).isTrue();
        assertThat(r.path("alert_timeline").size()).isPositive();
        assertThat(r.path("metrics_1d_by_model").isObject()).isTrue();
        assertThat(out.toString(StandardCharsets.UTF_8)).contains("demo sent: requests=");
    }

    @Test
    void aRejectedCallToTheCollectorExitsWithTwo() {
        int code = run("evals", "run", "--variant", "lite", "--collector", collector(), "--api-key", "wrong-key");

        assertThat(code).isEqualTo(2);
        assertThat(err.toString(StandardCharsets.UTF_8)).contains("error: POST /v1/offline/runs returned HTTP 401");
    }
}
