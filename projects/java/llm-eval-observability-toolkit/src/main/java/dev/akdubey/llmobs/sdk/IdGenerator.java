package dev.akdubey.llmobs.sdk;

import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Random;

/**
 * Trace and span ids in the W3C trace context format: 32 and 16 lower-case hex characters, never all zero.
 * {@link #random()} is for real traffic. {@link #deterministic(String)} is the scheme of the shared contract
 * ({@code docs/contract.md}) for the demo and offline runs: trace n is {@code sha256(S + "|trace|" + n)} cut to
 * 32 hex characters and span m {@code sha256(S + "|span|" + m)} cut to 16, counters from 0, so both
 * implementations produce the same ids, sampling decisions and goldens.
 *
 * @author Animesh Kumar Dubey
 */
public interface IdGenerator {

    String traceId();

    String spanId();

    static IdGenerator random() {
        return new Hex(new SecureRandom());
    }

    static IdGenerator seeded(long seed) {
        return new Hex(new Random(seed));
    }

    static IdGenerator deterministic(String seed) {
        return new Deterministic(seed);
    }

    /** The contract's counter-based ids. */
    final class Deterministic implements IdGenerator {
        private final String seed;
        private long traces;
        private long spans;

        Deterministic(String seed) {
            this.seed = seed;
        }

        @Override
        public synchronized String traceId() {
            return Units.sha256Hex(seed + "|trace|" + traces++).substring(0, 32);
        }

        @Override
        public synchronized String spanId() {
            return Units.sha256Hex(seed + "|span|" + spans++).substring(0, 16);
        }
    }

    /** Hex ids from a {@link Random}; synchronized because {@link Random} sequences must not interleave. */
    final class Hex implements IdGenerator {
        private final Random random;

        Hex(Random random) {
            this.random = random;
        }

        @Override
        public synchronized String traceId() {
            return next(16);
        }

        @Override
        public synchronized String spanId() {
            return next(8);
        }

        private String next(int bytes) {
            byte[] b = new byte[bytes];
            do {
                random.nextBytes(b);
            } while (allZero(b));
            return HexFormat.of().formatHex(b);
        }

        private static boolean allZero(byte[] b) {
            for (byte x : b) {
                if (x != 0) {
                    return false;
                }
            }
            return true;
        }
    }
}
