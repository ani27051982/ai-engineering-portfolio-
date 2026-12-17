package dev.akdubey.regrag.retrieval;

import java.util.Locale;

/**
 * Which ranking a search uses: lexical only, dense only, or both fused with Reciprocal Rank Fusion.
 *
 * @author Animesh Kumar Dubey
 */
public enum RetrievalMode {
    HYBRID, BM25, DENSE;

    public static RetrievalMode parse(String value) {
        if (value == null || value.isBlank()) {
            return HYBRID;
        }
        try {
            return valueOf(value.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("mode must be hybrid, bm25 or dense, got '" + value + "'");
        }
    }

    public String wire() {
        return name().toLowerCase(Locale.ROOT);
    }
}
