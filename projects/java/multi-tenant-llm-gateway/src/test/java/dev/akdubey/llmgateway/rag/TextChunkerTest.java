package dev.akdubey.llmgateway.rag;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class TextChunkerTest {

    @Test
    void splitsOnSentencesWithinSizeLimit() {
        var chunks = TextChunker.chunk("First sentence here. Second one. Third sentence is longer.", 30);
        assertThat(chunks).containsExactly("First sentence here.", "Second one.", "Third sentence is longer.");
    }

    @Test
    void hardSplitsVeryLongSentences() {
        assertThat(TextChunker.chunk("x".repeat(25), 10)).hasSize(3);
    }
}
