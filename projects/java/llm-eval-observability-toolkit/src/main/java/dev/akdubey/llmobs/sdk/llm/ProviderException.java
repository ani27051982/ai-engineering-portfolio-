package dev.akdubey.llmobs.sdk.llm;

/**
 * A failed model call. {@code status} is the HTTP status when there was one (0 otherwise).
 *
 * @author Animesh Kumar Dubey
 */
public class ProviderException extends RuntimeException {

    private final int status;

    public ProviderException(String message, int status) {
        super(message);
        this.status = status;
    }

    public ProviderException(String message, Throwable cause) {
        super(message, cause);
        this.status = 0;
    }

    public int status() {
        return status;
    }

    /**
     * The span's {@code error.type}: {@code rate_limit} (429), {@code timeout} (408, 504), {@code auth} (401, 403),
     * {@code server_error} (other 5xx), {@code connection} (no HTTP status) or {@code provider_error}.
     */
    public String errorType() {
        return switch (status) {
            case 429 -> "rate_limit";
            case 408, 504 -> "timeout";
            case 401, 403 -> "auth";
            case 0 -> "connection";
            default -> status >= 500 ? "server_error" : "provider_error";
        };
    }
}
