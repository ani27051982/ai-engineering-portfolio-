package dev.akdubey.regrag.retrieval;

import java.util.List;

/**
 * Turns text into an L2-normalised vector. The offline default is {@link HashingEmbedder}; a real embedding
 * endpoint plugs in behind the same interface ({@link HttpEmbedder}).
 *
 * @author Animesh Kumar Dubey
 */
public interface Embedder {

    /** Shown in /readyz, the UI and the eval report, e.g. {@code hashing-ngram-384 (offline stand-in)}. */
    String name();

    int dimensions();

    /** True for the deterministic offline stand-in, which is not a learned model. */
    boolean standIn();

    /** Embeds a text of the corpus. */
    float[] embed(String text);

    /** Embeds a question; some providers want to know that it is one. */
    default float[] embedQuery(String text) {
        return embed(text);
    }

    default List<float[]> embedAll(List<String> texts) {
        return texts.stream().map(this::embed).toList();
    }

    static float[] normalise(float[] v) {
        double sum = 0;
        for (float x : v) {
            sum += (double) x * x;
        }
        if (sum == 0) {
            return v;
        }
        float inv = (float) (1.0 / Math.sqrt(sum));
        for (int i = 0; i < v.length; i++) {
            v[i] *= inv;
        }
        return v;
    }

    static double dot(float[] a, float[] b) {
        double s = 0;
        for (int i = 0; i < a.length; i++) {
            s += (double) a[i] * b[i];
        }
        return s;
    }
}
