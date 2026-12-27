package dev.akdubey.llmgateway.cache;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.api.dto.ChatRequest;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Optional;
import java.util.TreeSet;

/**
 * Exact-match response cache with a TTL. The key always starts with the tenant id, so one
 * tenant can never be served another tenant's cached answer. {@link CaffeineResponseCache}
 * keeps entries in this process; {@link RedisResponseCache} shares them across replicas.
 *
 * @author Animesh Kumar Dubey
 */
public interface ResponseCache {

    /**
     * The key with the tenant's current generation. Taken once, before the documents are read, and
     * used for both {@link #get} and {@link #put}: an answer that was being written while a document
     * was ingested is then stored under the old generation, where nobody reads it.
     */
    CacheKey current(CacheKey key);

    Optional<ChatResponse> get(CacheKey key);

    void put(CacheKey key, ChatResponse response);

    /** Starts a new generation, so no cached answer of the tenant is read again, for example after an ingest. */
    void invalidateTenant(String tenantId);

    static CacheKey key(String tenantId, ChatRequest request) {
        StringBuilder prompt = new StringBuilder();
        for (ChatMessage m : request.messages()) {
            prompt.append(m.role()).append(':').append(normalize(m.content())).append('\n');
        }
        prompt.append("rag:").append(request.useRag()).append('\n');
        prompt.append("tools:").append(new TreeSet<>(request.tools()));
        return new CacheKey(tenantId, request.model(), sha256(prompt.toString()), null);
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
