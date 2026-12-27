// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.stereotype.Component;

/**
 * Seals what the gateway keeps in Redis (AES-256-GCM) and signs the session cookie. Whoever reads Redis learns
 * nothing from it, and whoever changes something there is noticed.
 */
@Component
public class Sealer {
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final String AES = "AES/GCM/NoPadding";
    private static final String HMAC = "HmacSHA256";
    private final SecureRandom random = new SecureRandom();
    private final List<byte[]> keys;

    public Sealer(Settings settings) {
        keys = settings.sessionKeys().stream().map(Base64.getDecoder()::decode).toList();
    }

    /** The place is part of the seal: a sealed value that is copied to another place does not open there. */
    byte[] seal(byte[] plain, String place) {
        byte[] nonce = new byte[NONCE_BYTES];
        random.nextBytes(nonce);
        byte[] sealed = run(Cipher.ENCRYPT_MODE, keys.getFirst(), nonce, plain, 0, place).orElseThrow();
        return ByteBuffer.allocate(NONCE_BYTES + sealed.length).put(nonce).put(sealed).array();
    }

    /** Empty when nobody with one of our keys has sealed this for this place. */
    Optional<byte[]> open(byte[] sealed, String place) {
        if (sealed.length < NONCE_BYTES) {
            return Optional.empty();
        }
        byte[] nonce = ByteBuffer.wrap(sealed).slice(0, NONCE_BYTES).array().clone();
        return keys.stream().flatMap(key -> run(Cipher.DECRYPT_MODE, key, nonce, sealed, NONCE_BYTES, place).stream())
                .findFirst();
    }

    private static Optional<byte[]> run(int mode, byte[] key, byte[] nonce, byte[] input, int from, String place) {
        try {
            Cipher cipher = Cipher.getInstance(AES);
            cipher.init(mode, new SecretKeySpec(hmac(key, "seal"), "AES"),
                    new GCMParameterSpec(TAG_BITS, nonce, 0, NONCE_BYTES));
            cipher.updateAAD(place.getBytes(StandardCharsets.UTF_8));
            return Optional.of(cipher.doFinal(input, from, input.length - from));
        } catch (GeneralSecurityException notOurs) {
            return Optional.empty();
        }
    }

    String sign(String text) {
        return text + "." + signature(keys.getFirst(), text);
    }

    /** The text without its signature; empty when the signature is not ours. */
    Optional<String> verified(String signed) {
        int dot = signed.lastIndexOf('.');
        if (dot < 0) {
            return Optional.empty();
        }
        String text = signed.substring(0, dot);
        byte[] given = signed.substring(dot + 1).getBytes(StandardCharsets.UTF_8);
        return keys.stream().anyMatch(key -> MessageDigest.isEqual(given,
                signature(key, text).getBytes(StandardCharsets.UTF_8))) ? Optional.of(text) : Optional.empty();
    }

    private static String signature(byte[] key, String text) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(hmac(hmac(key, "cookie"), text));
    }

    private static byte[] hmac(byte[] key, String text) {
        try {
            Mac mac = Mac.getInstance(HMAC);
            mac.init(new SecretKeySpec(key, HMAC));
            return mac.doFinal(text.getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
