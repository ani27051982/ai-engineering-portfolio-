package dev.akdubey.regrag.pipeline;

import dev.akdubey.regrag.citation.SentenceCheck;
import dev.akdubey.regrag.policy.RefusalReason;
import dev.akdubey.regrag.retrieval.RankedChunk;
import java.time.LocalDate;
import java.util.List;

/**
 * Everything the pipeline decided for one question: the answer or the refusal, the citations, what was retrieved,
 * and the generator's sentences as checked before ({@code draft}) and after ({@code kept}) the citation check. The
 * eval measures hallucination on {@code draft}; the user only ever sees {@code kept}.
 *
 * @param detail        extra context for a refusal (e.g. "malformed model output"); never contains the question
 * @param questionForAudit the question as it may be stored: redacted when it contained personal data
 * @param piiKinds      kinds of personal data found (empty when none)
 * @author Animesh Kumar Dubey
 */
public record AskOutcome(
        String answer,
        List<Citation> citations,
        boolean refused,
        RefusalReason refusalReason,
        String detail,
        List<RankedChunk> retrieval,
        List<SentenceCheck> draft,
        List<SentenceCheck> kept,
        String generator,
        LocalDate asOf,
        String corpusVersion,
        String questionForAudit,
        List<String> piiKinds) {

    public AskOutcome {
        citations = List.copyOf(citations);
        retrieval = List.copyOf(retrieval);
        draft = List.copyOf(draft);
        kept = List.copyOf(kept);
        piiKinds = List.copyOf(piiKinds);
    }
}
