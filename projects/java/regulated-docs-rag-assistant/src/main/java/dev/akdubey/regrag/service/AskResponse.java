package dev.akdubey.regrag.service;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import dev.akdubey.regrag.citation.SentenceCheck;
import dev.akdubey.regrag.pipeline.AskOutcome;
import dev.akdubey.regrag.pipeline.Citation;
import java.time.LocalDate;
import java.util.List;

/**
 * The body of {@code POST /v1/ask} (snake_case on the wire). {@code sentences} are the sentences of the answer with
 * the citation checker's verdict. Of the sentences the check removed only the number is given, never the text.
 *
 * @param removedSentences how many sentences the citation check removed
 * @param citationCheck    false when the check is switched off, so {@code sentences} may hold unsupported ones
 * @param rankingNote      set when the sections were not ranked the configured way (the embedding service failed)
 *
 * @author Animesh Kumar Dubey
 */
@JsonIgnoreProperties(ignoreUnknown = true) // a cache entry of another release may have other fields
public record AskResponse(
        String requestId,
        String answer,
        List<Citation> citations,
        boolean refused,
        String refusalReason,
        String detail,
        List<HitView> retrieval,
        List<SentenceView> sentences,
        int removedSentences,
        boolean citationCheck,
        String rankingNote,
        LocalDate asOf,
        String mode,
        String generator,
        boolean generatorStandIn,
        String corpusVersion,
        boolean cached,
        double latencyMs) {

    /** One generator sentence after the citation check. */
    public record SentenceView(String text, List<String> markers, boolean supported, String issue, double overlap,
            List<String> supportingChunkIds) {

        static SentenceView of(SentenceCheck c) {
            return new SentenceView(c.text(), c.markers().stream().map(m -> m.render()).toList(), c.supported(),
                    c.issue(), Math.round(c.bestOverlap() * 10000) / 10000.0, c.supportingChunkIds());
        }
    }

    public static AskResponse of(String requestId, AskOutcome o, String mode, boolean citationCheck, boolean standIn,
            double latencyMs) {
        return new AskResponse(requestId, o.answer(), o.citations(), o.refused(),
                o.refused() ? o.refusalReason().name() : null, o.detail(),
                o.retrieval().stream().map(HitView::of).toList(), o.kept().stream().map(SentenceView::of).toList(),
                o.draft().size() - o.kept().size(), citationCheck, o.rankingNote(),
                o.asOf(), mode, o.generator(), standIn, o.corpusVersion(), false, latencyMs);
    }

    /** The same answer under a new request id, marked as served from the cache. */
    public AskResponse servedFromCache(String newRequestId, double newLatencyMs) {
        return new AskResponse(newRequestId, answer, citations, refused, refusalReason, detail, retrieval, sentences,
                removedSentences, citationCheck, rankingNote, asOf, mode, generator, generatorStandIn, corpusVersion,
                true, newLatencyMs);
    }
}
