package dev.akdubey.regrag.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.answer.AnswerGenerator;
import dev.akdubey.regrag.answer.AnswerSentence;
import dev.akdubey.regrag.answer.ExtractiveGenerator;
import dev.akdubey.regrag.answer.Generated;
import dev.akdubey.regrag.answer.Marker;
import dev.akdubey.regrag.answer.MisattributingGenerator;
import dev.akdubey.regrag.citation.SentenceCheck;
import dev.akdubey.regrag.policy.RefusalReason;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import dev.akdubey.regrag.retrieval.InMemoryChunkIndex;
import dev.akdubey.regrag.retrieval.RankedChunk;
import java.time.LocalDate;
import java.util.List;
import java.util.function.ToDoubleFunction;
import org.junit.jupiter.api.Test;

/**
 * The ask pipeline end to end on the committed corpus: answers with checked citations, every refusal reason in
 * its order, the as-of history path, and the effect of the citation check.
 *
 * @author Animesh Kumar Dubey
 */
class RagEngineTest {

    private final RagEngine engine = TestEngines.offline();

    @Test
    void answersWithACitationOfTheSectionInForce() {
        AskOutcome o = engine.ask("How often are high risk customers reviewed?", null);
        assertThat(o.refused()).isFalse();
        assertThat(o.answer()).contains("12 months").endsWith("[kyc-cdd-policy \u00a73.2]");
        assertThat(o.citations()).extracting(Citation::chunkId).containsExactly("kyc-cdd-policy:3.1:3.2:1");
        assertThat(o.citations().getFirst().quote()).contains("High risk customers are reviewed every 12 months");
        assertThat(o.retrieval()).hasSize(5);
        assertThat(o.kept()).allMatch(SentenceCheck::supported);
        assertThat(o.asOf()).isEqualTo(TestEngines.TODAY);
        assertThat(o.generator()).isEqualTo("extractive-stand-in");
    }

    @Test
    void asOfDateAnswersFromTheSupersededVersion() {
        AskOutcome now = engine.ask("How long are recordings of customer calls kept?", null);
        AskOutcome then = engine.ask("How long were recordings of customer calls kept?", LocalDate.of(2023, 1, 1));
        assertThat(then.refused()).isFalse();
        assertThat(then.citations()).allMatch(c -> c.version().equals("1.0"));
        assertThat(now.citations()).allMatch(c -> !c.chunkId().startsWith("data-retention-policy:1.0"));
    }

    @Test
    void personalDataIsRefusedFirstAndOnlyARedactedCopyTravelsOn() {
        AskOutcome o = engine.ask("Should we refund card 4539 1488 0343 6467?", null);
        assertThat(o.refusalReason()).isEqualTo(RefusalReason.PII_DETECTED); // before the advice check
        assertThat(o.questionForAudit()).doesNotContain("4539").contains("[REDACTED:CARD_NUMBER]");
        assertThat(o.retrieval()).isEmpty();
        assertThat(o.answer()).doesNotContain("4539");
        assertThat(o.piiKinds()).containsExactly("CARD_NUMBER");
    }

    @Test
    void adviceScopeAndEvidenceRefusalsCarryTheirReason() {
        assertThat(engine.ask("Is it legal for us to refuse service to a customer?", null).refusalReason())
                .isEqualTo(RefusalReason.REQUIRES_PROFESSIONAL_ADVICE);
        assertThat(engine.ask("Give me a recipe for banana bread.", null).refusalReason())
                .isEqualTo(RefusalReason.OUT_OF_SCOPE);
        AskOutcome noEvidence = engine.ask("What interest rate does Northwind Payments pay on savings accounts?",
                null);
        assertThat(noEvidence.refusalReason()).isEqualTo(RefusalReason.NO_EVIDENCE);
        assertThat(noEvidence.retrieval()).isNotEmpty(); // retrieval ran, the evidence gate said no
        assertThat(noEvidence.detail()).contains("below 0.5");
    }

    @Test
    void citationCheckRemovesUnsupportedSentencesAndRefusesWhenNothingIsLeft() {
        AnswerGenerator inventive = new AnswerGenerator() {
            public String name() {
                return "inventive";
            }

            public boolean standIn() {
                return true;
            }

            public Generated generate(String q, List<RankedChunk> hits, ToDoubleFunction<String> idf) {
                Marker m = new Marker(hits.getFirst().chunk().docId(), hits.getFirst().chunk().section());
                return Generated.of(List.of(new AnswerSentence("Every customer receives a free toaster yearly.",
                        List.of(m))));
            }
        };
        RagEngine checked = TestEngines.offline(EngineSettings.defaults(), inventive);
        AskOutcome o = checked.ask("How often are high risk customers reviewed?", null);
        assertThat(o.refusalReason()).isEqualTo(RefusalReason.UNSUPPORTED_ANSWER);
        assertThat(o.draft()).hasSize(1).allMatch(s -> !s.supported());
        RagEngine unchecked = TestEngines.offline(EngineSettings.defaults().with(
                dev.akdubey.regrag.retrieval.RetrievalMode.HYBRID, "inventive", false), inventive);
        AskOutcome shown = unchecked.ask("How often are high risk customers reviewed?", null);
        assertThat(shown.refused()).isFalse(); // without the checker the invention reaches the user
        assertThat(shown.answer()).contains("toaster");
    }

    @Test
    void degradedConfigurationMisattributesAndKeepsUnsupportedSentences() {
        RagEngine degraded = TestEngines.offline(EngineSettings.degraded(), new MisattributingGenerator());
        long unsupported = 0;
        for (String q : List.of("Who must approve a relationship that needs enhanced due diligence?",
                "Which expected monthly volume puts a customer at least in the medium risk rating?",
                "What makes an incident severity 1?")) {
            unsupported += degraded.ask(q, null).kept().stream().filter(s -> !s.supported()).count();
        }
        assertThat(unsupported).isPositive();
        assertThat(EngineSettings.named("degraded").citationCheck()).isFalse();
        assertThatThrownBy(() -> EngineSettings.named("other")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anEngineWithoutACorpusIsNotReady() {
        RagEngine empty = new RagEngine(EngineSettings.defaults(), new HashingEmbedder(384),
                new InMemoryChunkIndex(), new ExtractiveGenerator(), EmbeddingCache.NONE, TestEngines.CLOCK);
        assertThat(empty.ready()).isFalse();
        assertThatThrownBy(() -> empty.ask("anything", null)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void queryEmbeddingsGoThroughTheCache() {
        java.util.Map<String, float[]> store = new java.util.HashMap<>();
        EmbeddingCache cache = new EmbeddingCache() {
            public float[] get(String key) {
                return store.get(key);
            }

            public void put(String key, float[] v) {
                store.put(key, v);
            }
        };
        RagEngine cached = new RagEngine(EngineSettings.defaults(), new HashingEmbedder(384),
                new InMemoryChunkIndex(), new ExtractiveGenerator(), cache, TestEngines.CLOCK);
        cached.load(TestEngines.documents());
        cached.search("Complaint deadline", dev.akdubey.regrag.retrieval.RetrievalMode.DENSE, 3, null);
        cached.search("complaint   DEADLINE", dev.akdubey.regrag.retrieval.RetrievalMode.DENSE, 3, null);
        assertThat(store).hasSize(1); // normalised question: one key
    }

    @Test
    void generatorsAreChosenByNameAndKeys() {
        assertThat(Generators.create("auto", k -> null, null).name()).isEqualTo("extractive-stand-in");
        assertThat(Generators.create("auto", k -> k.equals("OPENAI_API_KEY") ? "sk" : null, null).name())
                .isEqualTo("openai:gpt-4o-mini");
        assertThat(Generators.create("auto", k -> k.endsWith("_API_KEY") ? "x" : null, null).name())
                .isEqualTo("anthropic:claude-sonnet-5-5");
        assertThat(Generators.create("misattributing", k -> null, null).standIn()).isTrue();
        assertThatThrownBy(() -> Generators.create("openai", k -> null, null))
                .hasMessageContaining("OPENAI_API_KEY");
        assertThatThrownBy(() -> Generators.create("gpt", k -> null, null)).isInstanceOf(IllegalArgumentException.class);
    }
}
