package dev.akdubey.llmobs.api;

import dev.akdubey.llmobs.config.LlmobsProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.stereotype.Component;

/**
 * Checks the {@code X-API-Key} header on every write endpoint ({@code POST /v1/traces},
 * {@code POST /v1/alerts/evaluate}, {@code POST /v1/offline/runs}). With no keys configured the
 * service is open (local and demo use); reads never need a key.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class ApiKeyGuard {

    private final LlmobsProperties props;

    public ApiKeyGuard(LlmobsProperties props) {
        this.props = props;
    }

    /** Returns the key that identifies the caller (used as the rate-limit bucket), or throws 401. */
    public String authenticate(String apiKey) {
        if (props.apiKeys().isEmpty()) {
            // Any other bucket name would come from the caller, who could then make up a new one per request.
            return "anonymous";
        }
        if (apiKey == null) {
            throw new ApiException(401, "missing X-API-Key");
        }
        byte[] given = apiKey.getBytes(StandardCharsets.UTF_8);
        for (String k : props.apiKeys()) {
            // Constant-time comparison, so the response time does not leak how much of a key matched.
            if (MessageDigest.isEqual(given, k.getBytes(StandardCharsets.UTF_8))) {
                return k;
            }
        }
        throw new ApiException(401, "unknown API key");
    }
}
