package dev.akdubey.llmgateway.tenant;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;

/**
 * API keys are stored only as SHA-256 hashes. A key issued by the gateway carries 256 random
 * bits, so a fast hash is enough (a slow password hash protects low-entropy secrets) and lets
 * the lookup be an indexed equality on the hash instead of a scan.
 *
 * @author Animesh Kumar Dubey
 */
public final class ApiKeys {

    private static final SecureRandom RANDOM = new SecureRandom();

    private ApiKeys() {
    }

    public static byte[] hash(String apiKey) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(apiKey.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String hashHex(String apiKey) {
        return HexFormat.of().formatHex(hash(apiKey));
    }

    /** A new secret in the form {@code gw_<43 base64url chars>}. */
    public static String newKey() {
        byte[] bytes = new byte[32];
        RANDOM.nextBytes(bytes);
        return "gw_" + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /** Public identifier of a key: safe to log and show, useless for authentication. */
    public static String keyId(String apiKey) {
        return "key_" + hashHex(apiKey).substring(0, 12);
    }
}
