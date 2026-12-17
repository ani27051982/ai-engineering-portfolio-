package dev.akdubey.llmobs.sdk;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;

/**
 * Deterministic hashing shared with the Python implementation (see {@code data/variants.yaml} and
 * {@code config/evaluators.yaml}).
 *
 * <p>{@link #unit(String)} is the first 8 bytes of SHA-256 of the UTF-8 key read as an unsigned big-endian
 * integer, divided by 2^64. The integer is converted to a double with round-to-nearest ({@link BigInteger#doubleValue})
 * and then scaled by a power of two, which is exactly what Python's {@code int / 2**64} computes, so both languages
 * get the same double for the same key and make the same sampling and stand-in choices.
 *
 * @author Animesh Kumar Dubey
 */
public final class Units {

    private static final double TWO_POW_64 = 18446744073709551616.0;

    private Units() {
    }

    public static byte[] sha256(String text) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String sha256Hex(String text) {
        return HexFormat.of().formatHex(sha256(text));
    }

    /** A number in [0, 1) for {@code key}. */
    public static double unit(String key) {
        byte[] first8 = Arrays.copyOf(sha256(key), 8);
        return new BigInteger(1, first8).doubleValue() / TWO_POW_64;
    }
}
