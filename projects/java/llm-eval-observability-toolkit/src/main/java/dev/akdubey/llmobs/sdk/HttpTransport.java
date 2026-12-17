package dev.akdubey.llmobs.sdk;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/**
 * The one HTTP call the SDK and the model adapters make: POST a JSON body, get the status and body back.
 * Tests replace it with a lambda, so nothing in the test suite talks to a real endpoint.
 *
 * @author Animesh Kumar Dubey
 */
@FunctionalInterface
public interface HttpTransport {

    Response post(URI uri, Map<String, String> headers, String body) throws IOException;

    record Response(int status, String body) {
    }

    /** {@link HttpClient} with a timeout per request and no proxy for local collectors. */
    static HttpTransport jdk(Duration timeout) {
        HttpClient client = HttpClient.newBuilder().connectTimeout(timeout).build();
        return (uri, headers, body) -> {
            HttpRequest.Builder b = HttpRequest.newBuilder(uri).timeout(timeout)
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            headers.forEach(b::header);
            try {
                HttpResponse<String> r = client.send(b.build(), HttpResponse.BodyHandlers.ofString());
                return new Response(r.statusCode(), r.body());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted", e);
            }
        };
    }
}
