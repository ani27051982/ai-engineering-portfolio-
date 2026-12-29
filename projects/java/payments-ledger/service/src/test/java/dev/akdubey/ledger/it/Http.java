package dev.akdubey.ledger.it;

import dev.akdubey.ledger.config.Json;
import dev.akdubey.ledger.support.TestRealm;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * A small HTTP client for the integration tests that start the service on a random port: real sockets, real
 * threads, so concurrent requests really are concurrent. It is signed in with every role that changes something.
 *
 * @author Animesh Kumar Dubey
 */
final class Http {

    /** One response: status, the Idempotent-Replayed header and the parsed body. */
    record Reply(int status, boolean replayed, String body, JsonNode json) {
    }

    private static final ObjectMapper MAPPER = Json.newMapper();
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final String base;
    private final String token = TestRealm.shared().person("tester", "payments-operator", "finance", "admin");

    Http(int port) {
        this.base = "http://localhost:" + port;
    }

    Reply post(String path, String key, String json) {
        return send(HttpRequest.newBuilder(URI.create(base + path)).header("Content-Type", "application/json")
                .header("Idempotency-Key", key).POST(HttpRequest.BodyPublishers.ofString(json)));
    }

    Reply postCsv(String path, String key, String csv) {
        return send(HttpRequest.newBuilder(URI.create(base + path)).header("Content-Type", "text/csv")
                .header("Idempotency-Key", key).header("X-File-Name", "it.csv")
                .POST(HttpRequest.BodyPublishers.ofString(csv)));
    }

    Reply get(String path) {
        return send(HttpRequest.newBuilder(URI.create(base + path)).GET());
    }

    private Reply send(HttpRequest.Builder builder) {
        try {
            builder.header("Authorization", "Bearer " + token);
            HttpResponse<String> r = client.send(builder.timeout(Duration.ofSeconds(20)).build(),
                    HttpResponse.BodyHandlers.ofString());
            JsonNode json = r.body().isEmpty() ? null : MAPPER.readTree(r.body());
            return new Reply(r.statusCode(), r.headers().firstValue("Idempotent-Replayed").isPresent(), r.body(),
                    json);
        } catch (Exception e) {
            throw new IllegalStateException("HTTP call failed: " + e, e);
        }
    }
}
