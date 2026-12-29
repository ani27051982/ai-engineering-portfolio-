package dev.akdubey.regrag.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

/**
 * The 1 MB body limit on a real server: refused from the declared length, and counted for a chunked body.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "regrag.pipeline.generator=extractive")
class BodyLimitTest {

    @LocalServerPort
    int port;

    private HttpResponse<String> ask(HttpRequest.BodyPublisher body) throws Exception {
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create("http://localhost:" + port
                + "/v1/ask")).version(HttpClient.Version.HTTP_1_1).header("Content-Type", "application/json").POST(body)
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private static byte[] question(int size) {
        return ("{\"question\":\"" + "x".repeat(size) + "\"}").getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void bodiesAboveOneMegabyteAreRefusedWithTheUsualErrorShape() throws Exception {
        HttpResponse<String> declared = ask(HttpRequest.BodyPublishers.ofByteArray(question(1_500_000)));
        assertThat(declared.statusCode()).isEqualTo(413);
        assertThat(declared.body()).contains("payload_too_large").contains("request_id").doesNotContain("xxxx");
        HttpResponse<String> chunked = ask(HttpRequest.BodyPublishers.ofInputStream(
                () -> new ByteArrayInputStream(question(1_500_000))));
        assertThat(chunked.statusCode()).isEqualTo(413);
        assertThat(chunked.body()).contains("payload_too_large");
        // below the limit the field's own rule answers, without repeating the text
        HttpResponse<String> tooLong = ask(HttpRequest.BodyPublishers.ofInputStream(
                () -> new ByteArrayInputStream(question(900_000))));
        assertThat(tooLong.statusCode()).isEqualTo(400);
        assertThat(tooLong.body()).doesNotContain("xxxx").hasSizeLessThan(300);
        assertThat(ask(HttpRequest.BodyPublishers.ofString("{\"question\":\"What makes an incident severity 1?\"}"))
                .statusCode()).isEqualTo(200);
    }
}
