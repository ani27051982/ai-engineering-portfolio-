package dev.akdubey.llmgateway.provider;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

/**
 * Runtime exception thrown when an LLM provider call fails. Its message is shown to the tenant in
 * the routing attempts, so it never holds the upstream response body or address.
 *
 * @author Animesh Kumar Dubey
 */
public class ProviderException extends RuntimeException {

    private static final Logger log = LoggerFactory.getLogger(ProviderException.class);

    private final long promptTokens;
    private final long completionTokens;

    public ProviderException(String message) {
        this(message, 0, 0);
    }

    /** A call that failed for the caller although the vendor reports tokens for it, such as a refusal. */
    public ProviderException(String message, long promptTokens, long completionTokens) {
        super(message);
        this.promptTokens = promptTokens;
        this.completionTokens = completionTokens;
    }

    public ProviderException(String message, Throwable cause) {
        super(message, cause);
        this.promptTokens = 0;
        this.completionTokens = 0;
    }

    /**
     * The failed HTTP call as status or kind of error only. Spring's own message quotes the response
     * body (which can name the operator's key or organisation) or the URL; it goes to the debug log.
     */
    static ProviderException callFailed(String provider, RestClientException e) {
        log.debug("{} call failed", provider, e);
        String reason = e instanceof RestClientResponseException r
                ? "HTTP " + r.getStatusCode().value() : e.getClass().getSimpleName();
        return new ProviderException(provider + " call failed (" + reason + ")", e);
    }

    public long promptTokens() {
        return promptTokens;
    }

    public long completionTokens() {
        return completionTokens;
    }
}
