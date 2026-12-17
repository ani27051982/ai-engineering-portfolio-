package dev.akdubey.regrag.text;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Tokenizer, stemmer and sentence splitter rules of data/SPEC.md.
 *
 * @author Animesh Kumar Dubey
 */
class TextTest {

    @Test
    void termsAreLowerCasedSplitOnNonAlphanumericsWithStopwordsDroppedAndPluralsStripped() {
        assertThat(Tokenizer.terms("How long are the KYC-records kept, in days?"))
                .containsExactly("long", "kyc", "record", "kept", "day");
    }

    @Test
    void stemmerFollowsTheSpecExactly() {
        assertThat(Tokenizer.stem("policies")).isEqualTo("policy");
        assertThat(Tokenizer.stem("days")).isEqualTo("day");
        assertThat(Tokenizer.stem("business")).isEqualTo("business");
        assertThat(Tokenizer.stem("status")).isEqualTo("status");
        assertThat(Tokenizer.stem("analysis")).isEqualTo("analysis");
        assertThat(Tokenizer.stem("ties")).isEqualTo("tie"); // too short for the ies rule, loses the s
        assertThat(Tokenizer.stem("has")).isEqualTo("has"); // three letters stay
    }

    @Test
    void sentencesSplitOnTerminalPunctuationBeforeCapitalOrDigitAndListItemsStandAlone() {
        String text = "First rule applies. 2 copies are kept! Is it so? yes it is.\n\n- item one\n- item two.";
        assertThat(Sentences.split(text)).containsExactly("First rule applies.", "2 copies are kept!",
                "Is it so? yes it is.", "item one", "item two.");
    }

    @Test
    void wordCountIsWhitespaceSeparated() {
        assertThat(Sentences.wordCount("  a  b\nc ")).isEqualTo(3);
        assertThat(Sentences.wordCount("   ")).isZero();
    }

    @Test
    void normalisedQuestionFoldsCaseAndSpaces() {
        assertThat(Tokenizer.normaliseQuestion("  How   LONG\tare  ")).isEqualTo("how long are");
    }
}
