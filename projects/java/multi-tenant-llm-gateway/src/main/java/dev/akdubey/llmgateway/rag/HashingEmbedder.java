package dev.akdubey.llmgateway.rag;

import java.util.Locale;
import java.util.Set;

/**
 * Placeholder embedding: a hashed bag of words (the "hashing trick").
 * It needs no model or network and is good enough to demonstrate retrieval
 * and tenant isolation. A real deployment would swap this for an embedding
 * model and store vectors in pgvector or a similar index.
 *
 * @author Animesh Kumar Dubey
 */
public class HashingEmbedder implements Embedder {

    private static final Set<String> STOP_WORDS = Set.of(
            "a", "an", "the", "is", "are", "was", "of", "to", "in", "on", "and", "or", "for", "what", "which",
            "who", "how", "do", "does", "it", "its", "be", "by", "with", "as", "at", "our", "we", "you", "i");

    private final int dimensions;

    public HashingEmbedder(int dimensions) {
        this.dimensions = dimensions;
    }

    @Override
    public float[] embed(String text) {
        float[] vector = new float[dimensions];
        for (String token : text.toLowerCase(Locale.ROOT).split("[^\\p{L}\\p{N}]+")) {
            if (token.isEmpty() || STOP_WORDS.contains(token)) {
                continue;
            }
            int h = token.hashCode() * 0x9E3779B1;
            int index = Math.floorMod(h, dimensions);
            vector[index] += ((h >>> 16) & 1) == 0 ? 1f : -1f;
        }
        double norm = 0;
        for (float v : vector) {
            norm += v * v;
        }
        if (norm > 0) {
            float inv = (float) (1.0 / Math.sqrt(norm));
            for (int i = 0; i < vector.length; i++) {
                vector[i] *= inv;
            }
        }
        return vector;
    }

    public static double cosine(float[] a, float[] b) {
        double dot = 0;
        for (int i = 0; i < a.length; i++) {
            dot += a[i] * b[i];
        }
        return dot;
    }
}
