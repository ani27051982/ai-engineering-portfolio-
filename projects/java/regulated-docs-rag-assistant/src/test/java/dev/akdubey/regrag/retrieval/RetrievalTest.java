package dev.akdubey.regrag.retrieval;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.pipeline.RagEngine;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * BM25 by hand, the stand-in embedder, Reciprocal Rank Fusion and the as-of filter.
 *
 * @author Animesh Kumar Dubey
 */
class RetrievalTest {

    @Test
    void fnv1aMatchesTheReferenceValues() {
        // Reference values of 32-bit FNV-1a: "" -> 0x811c9dc5, "a" -> 0xe40c292c, "foobar" -> 0xbf9cf968.
        assertThat(HashingEmbedder.fnv1a("")).isEqualTo(0x811c9dc5);
        assertThat(HashingEmbedder.fnv1a("a")).isEqualTo(0xe40c292c);
        assertThat(HashingEmbedder.fnv1a("foobar")).isEqualTo(0xbf9cf968);
    }

    @Test
    void standInVectorsAreUnitLengthDeterministicAndShareTrigrams() {
        HashingEmbedder e = new HashingEmbedder(384);
        float[] a = e.embed("notify the regulator");
        assertThat(Embedder.dot(a, a)).isCloseTo(1.0, within(1e-6));
        assertThat(e.embed("notify the regulator")).isEqualTo(a);
        double related = Embedder.dot(e.embed("notification"), e.embed("notify"));
        double unrelated = Embedder.dot(e.embed("chargeback"), e.embed("notify"));
        assertThat(related).isGreaterThan(unrelated);
        assertThat(e.embed("the of and")).containsOnly(0f); // stopwords only: zero vector, no NaN
        assertThat(e.standIn()).isTrue();
    }

    @Test
    void bm25ScoresByHandOnATinyCollection() {
        Map<String, List<String>> docs = new LinkedHashMap<>();
        docs.put("a", List.of("card", "refund"));
        docs.put("b", List.of("card", "dispute", "dispute", "deadline"));
        docs.put("c", List.of("retention"));
        Bm25Index bm25 = new Bm25Index(docs);
        // N=3, df(refund)=1: idf = ln(1 + (3-1+0.5)/(1+0.5)) = ln(1 + 2.5/1.5)
        assertThat(bm25.idf("refund")).isCloseTo(Math.log(1 + 2.5 / 1.5), within(1e-12));
        double avg = 7 / 3.0;
        double expected = bm25.idf("refund") * 1 * 2.2 / (1 + 1.2 * (1 - 0.75 + 0.75 * 2 / avg));
        List<Scored> hits = bm25.search(List.of("refund", "refund"), 10);
        assertThat(hits).hasSize(1);
        assertThat(hits.getFirst().score()).isCloseTo(expected, within(1e-12)); // repeated query terms count once
        assertThat(bm25.search(List.of("card"), 10)).extracting(Scored::chunkId).containsExactly("a", "b");
        assertThat(bm25.search(List.of("unknown"), 10)).isEmpty();
        // support: idf-weighted share of distinct terms; an unknown term weighs the most
        assertThat(bm25.support(List.of("card", "unknown"), Set.of("card")))
                .isCloseTo(bm25.idf("card") / (bm25.idf("card") + bm25.idf("unknown")), within(1e-12));
        assertThat(bm25.idf("unknown")).isGreaterThan(bm25.idf("refund"));
    }

    @Test
    void reciprocalRankFusionAddsOneOverKPlusRankAndBreaksTiesByChunkId() {
        List<Scored> fused = ReciprocalRankFusion.fuse(List.of(
                List.of(new Scored("x", 9), new Scored("y", 5)),
                List.of(new Scored("y", 0.9), new Scored("z", 0.5))), 60);
        assertThat(fused).extracting(Scored::chunkId).containsExactly("y", "x", "z");
        assertThat(fused.get(0).score()).isCloseTo(1 / 62.0 + 1 / 61.0, within(1e-12));
        assertThat(fused.get(1).score()).isCloseTo(1 / 61.0, within(1e-12));
        List<Scored> tie = ReciprocalRankFusion.fuse(List.of(List.of(new Scored("b", 1)),
                List.of(new Scored("a", 1))), 60);
        assertThat(tie).extracting(Scored::chunkId).containsExactly("a", "b");
    }

    @Test
    void hybridSearchReportsEachRankerAndFiltersSupersededVersions() {
        RagEngine engine = TestEngines.offline();
        List<RankedChunk> hits = engine.search("How long are recordings of customer calls kept?",
                RetrievalMode.HYBRID, 5, null);
        assertThat(hits).isNotEmpty();
        assertThat(hits).allMatch(h -> !h.chunk().version().equals("1.0") || !h.chunk().docId()
                .equals("data-retention-policy"));
        RankedChunk top = hits.getFirst();
        assertThat(top.rank()).isEqualTo(1);
        assertThat(top.bm25Rank()).isNotNull();
        assertThat(top.denseRank()).isNotNull();

        List<RankedChunk> history = engine.search("How long were recordings of customer calls kept?",
                RetrievalMode.HYBRID, 5, LocalDate.of(2023, 1, 1));
        assertThat(history.getFirst().chunk().chunkId()).isEqualTo("data-retention-policy:1.0:2.4:1");
        assertThat(history).noneMatch(h -> h.chunk().chunkId().startsWith("data-retention-policy:2.0"));
    }

    @Test
    void singleModesReturnOnlyTheirOwnRanksAndKCanExceedTheCandidateCount() {
        RagEngine engine = TestEngines.offline();
        assertThat(engine.search("complaint acknowledgement", RetrievalMode.BM25, 3, null))
                .allMatch(h -> h.denseRank() == null && h.bm25Rank() != null).hasSize(3);
        assertThat(engine.search("complaint acknowledgement", RetrievalMode.DENSE, 3, null))
                .allMatch(h -> h.bm25Rank() == null && h.denseRank() != null);
        // candidates = 5 but k = 10: each ranker is asked for max(candidates, k)
        var settings = dev.akdubey.regrag.pipeline.EngineSettings.defaults();
        var small = new dev.akdubey.regrag.pipeline.EngineSettings(settings.chunkMaxWords(),
                settings.chunkOverlapSentences(), 5, settings.rrfK(), settings.askK(), settings.answerTopN(),
                settings.minSupport(), settings.citationSupport(), true, RetrievalMode.HYBRID, "extractive");
        RagEngine few = TestEngines.offline(small, new dev.akdubey.regrag.answer.ExtractiveGenerator());
        assertThat(few.search("customer records retention", RetrievalMode.BM25, 10, null)).hasSize(10);
        assertThat(RetrievalMode.parse(null)).isEqualTo(RetrievalMode.HYBRID);
        assertThat(RetrievalMode.parse(" Dense ")).isEqualTo(RetrievalMode.DENSE);
    }
}
