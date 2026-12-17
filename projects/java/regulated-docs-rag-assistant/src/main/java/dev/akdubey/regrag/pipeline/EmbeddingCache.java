package dev.akdubey.regrag.pipeline;

/**
 * Cache of query embeddings keyed by embedder name and text hash. With Redis it is shared by all replicas;
 * the default does nothing (the hashing embedder is cheaper than a cache lookup).
 *
 * @author Animesh Kumar Dubey
 */
public interface EmbeddingCache {

    float[] get(String key);

    void put(String key, float[] vector);

    EmbeddingCache NONE = new EmbeddingCache() {
        @Override
        public float[] get(String key) {
            return null;
        }

        @Override
        public void put(String key, float[] vector) {
        }
    };
}
