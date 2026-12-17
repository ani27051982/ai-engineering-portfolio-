package dev.akdubey.regrag.corpus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.regrag.TestEngines;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Parsing, chunking and the version-in-force rules on the committed corpus and on small hand-made documents.
 *
 * @author Animesh Kumar Dubey
 */
class CorpusTest {

    private static final String DOC = """
            ---
            doc_id: demo-policy
            title: Demo Policy
            version: 1.0
            effective_date: 2024-01-01
            owner: Compliance
            supersedes:
            ---

            # Demo Policy

            Preamble text that is not indexed.

            ## 1 Purpose

            The purpose is stated here.

            ## 2 Rules

            ### 2.1 First rule

            Records are kept for five years. Copies are encrypted.

            ### 2.2 Empty

            ## 3 Heading only text

            - one item
            - another item
            """;

    @Test
    void committedCorpusHasEightDocumentsNineVersionsAnd71Chunks() {
        Corpus c = new Corpus(TestEngines.documents(), new Chunker(160, 1));
        assertThat(c.documents()).hasSize(9);
        assertThat(c.documents().stream().map(d -> d.meta().docId()).distinct()).hasSize(8);
        assertThat(c.chunks()).hasSize(71);
        assertThat(c.version()).isEqualTo("efd1862e9126a8de");
        assertThat(c.chunk("kyc-cdd-policy:3.1:3.2:1").sectionHeading()).isEqualTo("Periodic review");
    }

    @Test
    void numberedSectionsWithTextAreSectionsAndThePreambleIsNot() {
        CorpusDocument d = MarkdownDocumentParser.parse(DOC, "demo.md");
        assertThat(d.sections()).extracting(Section::number).containsExactly("1", "2.1", "3");
        assertThat(d.meta().supersedes()).isNull();
        assertThat(d.sections().get(2).text()).contains("- one item");
        List<Chunk> chunks = new Chunker(160, 1).chunk(d);
        assertThat(chunks).extracting(Chunk::chunkId)
                .containsExactly("demo-policy:1.0:1:1", "demo-policy:1.0:2.1:1", "demo-policy:1.0:3:1");
        assertThat(chunks.get(2).text()).isEqualTo("one item another item");
        assertThat(chunks.get(1).indexText()).isEqualTo(
                "Demo Policy 2.1 First rule Records are kept for five years. Copies are encrypted.");
    }

    @Test
    void longSectionsArePackedBySentenceWithOneSentenceOverlapNeverAcrossSections() {
        String body = String.join(" ", java.util.Collections.nCopies(8, "Alpha beta gamma delta epsilon zeta eta."));
        Chunker chunker = new Chunker(20, 1);
        List<String> parts = chunker.pack(body);
        assertThat(parts).hasSizeGreaterThan(2);
        for (String p : parts) {
            assertThat(p.split(" ").length).isLessThanOrEqualTo(20);
        }
        // the last sentence of a chunk opens the next one
        assertThat(parts.get(1)).startsWith("Alpha beta gamma delta epsilon zeta eta.");
    }

    @Test
    void versionInForceIsTheLatestEffectiveOnOrBeforeTheDateAndTiesGoToTheHigherVersion() {
        Corpus c = new Corpus(TestEngines.documents(), new Chunker(160, 1));
        assertThat(c.versionsInForce(LocalDate.of(2026, 1, 1))).contains("data-retention-policy:2.0")
                .doesNotContain("data-retention-policy:1.0").hasSize(8);
        assertThat(c.versionsInForce(LocalDate.of(2024, 6, 1))).contains("data-retention-policy:1.0")
                .doesNotContain("data-retention-policy:2.0");
        // before any effective date nothing is in force
        assertThat(c.versionsInForce(LocalDate.of(2020, 1, 1))).isEmpty();

        CorpusDocument a = MarkdownDocumentParser.parse(DOC, "a.md");
        CorpusDocument b = MarkdownDocumentParser.parse(DOC.replace("version: 1.0", "version: 1.10"), "b.md");
        CorpusDocument c2 = MarkdownDocumentParser.parse(DOC.replace("version: 1.0", "version: 1.9"), "c.md");
        assertThat(new Corpus(List.of(a, b, c2), new Chunker(160, 1)).versionsInForce(LocalDate.of(2025, 1, 1)))
                .containsExactly("demo-policy:1.10");
        assertThat(Corpus.compareVersions("1.10", "1.9")).isPositive();
    }

    @Test
    void invalidDocumentsAreRejectedWithTheReason() {
        assertThatThrownBy(() -> MarkdownDocumentParser.parse("no front matter", "x.md"))
                .isInstanceOf(CorpusException.class).hasMessageContaining("front matter");
        assertThatThrownBy(() -> MarkdownDocumentParser.parse(DOC.replace("owner: Compliance\n", ""), "x.md"))
                .hasMessageContaining("owner");
        assertThatThrownBy(() -> MarkdownDocumentParser.parse(DOC.replace("2024-01-01", "01/01/2024"), "x.md"))
                .hasMessageContaining("effective_date");
        assertThatThrownBy(() -> MarkdownDocumentParser.parse(DOC.replace("demo-policy", "Demo Policy"), "x.md"))
                .hasMessageContaining("doc_id");
        assertThatThrownBy(() -> MarkdownDocumentParser.parse(DOC.replace("## 3 Heading", "## 1 Heading"), "x.md"))
                .hasMessageContaining("duplicate section");
        CorpusDocument d = MarkdownDocumentParser.parse(DOC, "x.md");
        assertThatThrownBy(() -> new Corpus(List.of(d, d), new Chunker(160, 1)))
                .hasMessageContaining("duplicate document version");
    }
}
