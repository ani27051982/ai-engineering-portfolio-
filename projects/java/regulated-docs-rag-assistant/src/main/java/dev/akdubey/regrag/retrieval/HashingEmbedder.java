package dev.akdubey.regrag.retrieval;

import dev.akdubey.regrag.text.Tokenizer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Offline stand-in for an embedding model (labelled as such wherever it is shown), exactly as {@code data/SPEC.md}
 * defines it so the Java and Python builds produce the same vectors: for each term of the text, the feature
 * {@code w|term} with weight 1.0 and, for each character trigram of {@code <term>}, the feature {@code c|gram} with
 * weight 0.5. A feature is hashed with 32-bit FNV-1a over its UTF-8 bytes; the bucket is the hash modulo the
 * dimension and bit 31 picks the sign, so collisions cancel out on average instead of piling up. The sum is L2
 * normalised.
 *
 * <p>It is not semantic: it cannot match "erase" with "delete". Trigrams let "notify" and "notification" share
 * some signal. It is deterministic and fast, which is what the offline tests and the eval need.
 *
 * @author Animesh Kumar Dubey
 */
public final class HashingEmbedder implements Embedder {

    static final double TERM_WEIGHT = 1.0;
    static final double TRIGRAM_WEIGHT = 0.5;

    private final int dimensions;
    /** feature -> signed bucket (bucket + 1, negated for a negative sign); the vocabulary is small. */
    private final ConcurrentHashMap<String, Integer> buckets = new ConcurrentHashMap<>();

    public HashingEmbedder(int dimensions) {
        if (dimensions < 16) {
            throw new IllegalArgumentException("dimensions must be at least 16");
        }
        this.dimensions = dimensions;
    }

    @Override
    public String name() {
        return "hashing-stand-in-" + dimensions;
    }

    @Override
    public int dimensions() {
        return dimensions;
    }

    @Override
    public boolean standIn() {
        return true;
    }

    @Override
    public float[] embed(String text) {
        double[] acc = new double[dimensions];
        for (String term : Tokenizer.terms(text)) {
            add(acc, "w|" + term, TERM_WEIGHT);
            String padded = "<" + term + ">";
            for (int j = 0; j + 3 <= padded.length(); j++) {
                add(acc, "c|" + padded.substring(j, j + 3), TRIGRAM_WEIGHT);
            }
        }
        double norm = 0;
        for (double x : acc) {
            norm += x * x;
        }
        norm = Math.sqrt(norm);
        float[] v = new float[dimensions];
        for (int i = 0; i < dimensions; i++) {
            // Normalised in double precision first, then stored as float32 like the Python build's numpy arrays.
            v[i] = (float) (norm == 0 ? 0 : acc[i] / norm);
        }
        return v;
    }

    private void add(double[] acc, String feature, double weight) {
        int signed = buckets.computeIfAbsent(feature, f -> {
            int h = fnv1a(f);
            int bucket = Integer.remainderUnsigned(h, dimensions);
            return h < 0 ? -(bucket + 1) : bucket + 1;
        });
        if (signed < 0) {
            acc[-signed - 1] -= weight;
        } else {
            acc[signed - 1] += weight;
        }
    }

    /** 32-bit FNV-1a (offset 2166136261, prime 16777619); Java int arithmetic wraps exactly like mod 2^32. */
    static int fnv1a(String s) {
        int h = 0x811c9dc5;
        for (byte b : s.getBytes(StandardCharsets.UTF_8)) {
            h ^= (b & 0xff);
            h *= 0x01000193;
        }
        return h;
    }
}
