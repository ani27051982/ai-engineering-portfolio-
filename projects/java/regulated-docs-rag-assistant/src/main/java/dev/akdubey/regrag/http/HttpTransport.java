package dev.akdubey.regrag.http;

import java.net.URI;
import java.time.Duration;
import java.util.Map;

/**
 * The one seam between the model and embedding adapters and the network: a JSON POST. Production uses
 * {@link JdkHttpTransport}; tests pass a fake that records the request and returns a canned response, so no
 * test ever reaches a real provider.
 *
 * @author Animesh Kumar Dubey
 */
@FunctionalInterface
public interface HttpTransport {

    Response post(URI uri, Map<String, String> headers, String jsonBody, Duration timeout);

    /** Status code and body; transport failures are thrown as {@link TransportException}. */
    record Response(int status, String body) {
        public boolean ok() {
            return status >= 200 && status < 300;
        }
    }

    /** The provider could not be reached (connect error, timeout). */
    class TransportException extends RuntimeException {
        public TransportException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
