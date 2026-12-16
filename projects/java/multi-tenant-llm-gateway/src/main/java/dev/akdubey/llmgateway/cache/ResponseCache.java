package dev.akdubey.llmgateway.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.api.dto.ChatRequest;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import dev.akdubey.llmgateway.config.GatewayProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Optional;
import java.util.TreeSet;
import org.springframework.stereotype.Component;

/**
 * Exact-match response cache with a TTL. The key always starts with the tenant
 * id, so one tenant can never be served another tenant's cached answer.
 */
@Component
public class ResponseCache {

    private final Cache<String, ChatResponse> cache;

    public ResponseCache(GatewayProperties properties) {
        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(properties.cache().ttl())
                .maximumSize(properties.cache().maxSize())
                .build();
    }

    public Optional<ChatResponse> get(String key) {
        return Optional.ofNullable(cache.getIfPresent(key));
    }

    public void put(String key, ChatResponse response) {
        cache.put(key, response);
    }

    public static String key(String tenantId, ChatRequest request) {
        StringBuilder prompt = new StringBuilder();
        for (ChatMessage m : request.messages()) {
            prompt.append(m.role()).append(':').append(normalize(m.content())).append('\n');
        }
        prompt.append("rag:").append(request.useRag()).append('\n');
        prompt.append("tools:").append(new TreeSet<>(request.tools()));
        return tenantId + "|" + request.model() + "|" + sha256(prompt.toString());
    }

    /** Case and whitespace differences do not produce a different cache entry. */
    static String normalize(String text) {
        return text.strip().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT);
    }

    private static String sha256(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
