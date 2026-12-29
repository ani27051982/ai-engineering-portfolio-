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
 * @param modelFailed   the model could not be reached or its reply could not be used; such an outcome is not cached
 * @param rankingNote   set when the ranking is not the configured one (the embedding service failed), else null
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
        List<String> piiKinds,
        boolean modelFailed,
        String rankingNote) {

    /** The answer text in the audit record of a question that ended in an error. */
    public static final String NOT_PROCESSED = "The question could not be processed because of a technical error.";

    /** Replaces the text of {@code UNSUPPORTED_ANSWER} when it was the model that failed, not the citation check. */
    public static final String MODEL_FAILED = "The answer model could not be reached or its reply could not be used, "
            + "so there is no answer. Ask again in a minute.";

    public AskOutcome {
        citations = List.copyOf(citations);
        retrieval = List.copyOf(retrieval);
        draft = List.copyOf(draft);
        kept = List.copyOf(kept);
        piiKinds = List.copyOf(piiKinds);
    }

    /** A temporary failure behind this outcome: the same question may be answered better a moment later. */
    public boolean temporary() {
        return modelFailed || rankingNote != null;
    }

    AskOutcome asModelFailure() {
        return new AskOutcome(MODEL_FAILED, citations, refused, refusalReason, detail, retrieval, draft, kept,
                generator, asOf, corpusVersion, questionForAudit, piiKinds, true, rankingNote);
    }

    AskOutcome withRankingNote(String note) {
        return new AskOutcome(answer, citations, refused, refusalReason, detail, retrieval, draft, kept, generator,
                asOf, corpusVersion, questionForAudit, piiKinds, modelFailed, note);
    }
}
