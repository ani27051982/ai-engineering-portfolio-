package dev.akdubey.regrag.citation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.answer.AnswerSentence;
import dev.akdubey.regrag.answer.Marker;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The citation checker: valid markers, the 0.6 overlap threshold and the issue codes.
 *
 * @author Animesh Kumar Dubey
 */
class CitationCheckerTest {

    private final List<RankedChunk> retrieved = TestEngines.offline()
            .search("How often are high risk customers reviewed?", RetrievalMode.HYBRID, 5, null);
    private final CitationChecker checker = new CitationChecker(0.6);

    @Test
    void verbatimSentenceCitingItsSectionIsSupported() {
        SentenceCheck c = checker.check(List.of(new AnswerSentence(
                "High risk customers are reviewed every 12 months.", List.of(new Marker("kyc-cdd-policy", "3.2")))),
                retrieved).getFirst();
        assertThat(c.supported()).isTrue();
        assertThat(c.issue()).isNull();
        assertThat(c.supportingChunkIds()).containsExactly("kyc-cdd-policy:3.1:3.2:1");
        assertThat(c.bestOverlap()).isEqualTo(1.0);
    }

    @Test
    void unsupportedUncitedAndNotRetrievedSentencesGetTheirIssue() {
        List<SentenceCheck> checks = checker.check(List.of(
                new AnswerSentence("Customers receive a free toaster every winter.",
                        List.of(new Marker("kyc-cdd-policy", "3.2"))),
                new AnswerSentence("High risk customers are reviewed every 12 months.", List.of()),
                new AnswerSentence("High risk customers are reviewed every 12 months.",
                        List.of(new Marker("card-dispute-handling", "9.9")))), retrieved);
        assertThat(checks).extracting(SentenceCheck::issue)
                .containsExactly("not_supported", "no_citation", "citation_not_retrieved");
        assertThat(checks).noneMatch(SentenceCheck::supported);
    }

    @Test
    void overlapIsTheShareOfDistinctSentenceTermsInTheChunk() {
        assertThat(CitationChecker.overlap("records kept five years", "Records are kept for five years."))
                .isEqualTo(1.0);
        assertThat(CitationChecker.overlap("records kept ten days", "Records are kept for five years."))
                .isEqualTo(0.5);
        assertThat(CitationChecker.overlap("the of and", "anything")).isZero();
    }

    @Test
    void bestQuoteIsTheChunkSentenceSharingMostTerms() {
        String chunk = "Alerts are triaged within one day. Investigations close within 30 days of escalation.";
        assertThat(CitationChecker.bestQuote("How long do investigations take after escalation?", chunk))
                .isEqualTo("Investigations close within 30 days of escalation.");
    }
}
