package dev.akdubey.llmobs.sdk;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Pseudonymous user ids: the first 16 hex characters of SHA-256 of the raw id, so traces of one user can be
 * grouped without the collector learning who the user is.
 *
 * @author Animesh Kumar Dubey
 */
public final class UserIds {

    private UserIds() {
    }

    public static String pseudonymise(String rawUserId) {
        if (rawUserId == null) {
            return null;
        }
        try {
            byte[] h = MessageDigest.getInstance("SHA-256").digest(rawUserId.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(h).substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
