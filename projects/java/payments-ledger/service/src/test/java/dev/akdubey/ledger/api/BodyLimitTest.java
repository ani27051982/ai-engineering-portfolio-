package dev.akdubey.ledger.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

/**
 * Oversized bodies over a real socket: refused with 413 by their Content-Length, and while they are read when they
 * come without one (chunked), for CSV, multipart and JSON.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BodyLimitTest {

    private static final int MB = 1024 * 1024;

    @LocalServerPort
    int port;
    private final HttpClient client = HttpClient.newHttpClient();

    private HttpResponse<String> post(String path, String contentType, BodyPublisher body) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .version(HttpClient.Version.HTTP_1_1).header("Content-Type", contentType)
                .header("Idempotency-Key", UUID.randomUUID().toString()).POST(body).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static BodyPublisher chunked(byte[] body) {
        return BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body));
    }

    private static byte[] blanks(int size) {
        return " ".repeat(size).getBytes(StandardCharsets.US_ASCII);
    }

    private static void assertTooLarge(HttpResponse<String> r) {
        assertThat(r.statusCode()).as(r.body()).isEqualTo(413);
        assertThat(r.body()).contains("\"code\":\"payload_too_large\"").contains("\"request_id\":");
        assertThat(r.headers().firstValue("Content-Type").orElse("")).startsWith("application/problem+json");
    }

    @Test
    void aSettlementFileOverTenMegabytesIsRefused() throws Exception {
        assertTooLarge(post("/v1/reconciliations", "text/csv", BodyPublishers.ofByteArray(blanks(11 * MB))));
        assertTooLarge(post("/v1/reconciliations", "text/csv", chunked(blanks(11 * MB))));
        String multipart = "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"big.csv\"\r\n\r\n"
                + " ".repeat(11 * MB) + "\r\n--b--\r\n";
        assertTooLarge(post("/v1/reconciliations", "multipart/form-data; boundary=b",
                chunked(multipart.getBytes(StandardCharsets.US_ASCII))));
        // Just under the limit the parser answers.
        assertThat(post("/v1/reconciliations", "text/csv", chunked(blanks(10 * MB))).statusCode()).isEqualTo(400);
    }

    @Test
    void aJsonBodyOverOneMegabyteIsRefused() throws Exception {
        assertTooLarge(post("/v1/payments", "application/json", BodyPublishers.ofByteArray(blanks(2 * MB))));
        assertTooLarge(post("/v1/payments", "application/json", chunked(blanks(2 * MB))));
    }
}
