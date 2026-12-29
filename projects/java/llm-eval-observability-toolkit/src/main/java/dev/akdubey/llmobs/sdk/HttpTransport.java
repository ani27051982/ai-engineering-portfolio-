package dev.akdubey.llmobs.sdk;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The one HTTP call the SDK and the model adapters make: POST a JSON body, get the status and body back.
 * Tests replace it with a lambda, so nothing in the test suite talks to a real endpoint.
 *
 * @author Animesh Kumar Dubey
 */
@FunctionalInterface
public interface HttpTransport {

    Response post(URI uri, Map<String, String> headers, String body) throws IOException;

    /** @param retryAfter the Retry-After header, or null */
    record Response(int status, String body, String retryAfter) {
        public Response(int status, String body) {
            this(status, body, null);
        }
    }

    /** {@link HttpClient} with a timeout for the whole exchange and no proxy for local collectors. */
    static HttpTransport jdk(Duration timeout) {
        HttpClient client = HttpClient.newBuilder().connectTimeout(timeout).build();
        return (uri, headers, body) -> {
            HttpRequest.Builder b = HttpRequest.newBuilder(uri).timeout(timeout)
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            headers.forEach(b::header);
            CompletableFuture<HttpResponse<String>> answer = client.sendAsync(b.build(),
                    HttpResponse.BodyHandlers.ofString());
            try {
                // The request's own timeout ends with the headers; a body that never ends would hold the caller for good.
                HttpResponse<String> r = answer.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                return new Response(r.statusCode(), r.body(), r.headers().firstValue("Retry-After").orElse(null));
            } catch (ExecutionException e) {
                throw e.getCause() instanceof IOException io ? io : new IOException(e.getCause());
            } catch (TimeoutException e) {
                answer.cancel(true);
                throw new HttpTimeoutException("no complete answer within " + timeout.toMillis() + " ms");
            } catch (InterruptedException e) {
                answer.cancel(true);
                Thread.currentThread().interrupt();
                throw new IOException("interrupted", e);
            }
        };
    }
}
