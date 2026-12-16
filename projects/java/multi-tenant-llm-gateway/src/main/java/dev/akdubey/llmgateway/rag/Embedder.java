package dev.akdubey.llmgateway.rag;

/** Turns text into a fixed-length, L2-normalised vector. */
public interface Embedder {
    float[] embed(String text);
}
