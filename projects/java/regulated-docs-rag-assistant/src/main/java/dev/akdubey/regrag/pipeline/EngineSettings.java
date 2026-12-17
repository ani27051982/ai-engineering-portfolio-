package dev.akdubey.regrag.pipeline;

import dev.akdubey.regrag.retrieval.RetrievalMode;

/**
 * Every knob of the retrieval and answer pipeline in one record, so the API, the eval CLI and the tests build the
 * same engine from the same values. The defaults are those of {@code data/SPEC.md} and the Python build.
 * {@link #defaults()} is the configuration the README's numbers come from; {@link #degraded()} is the deliberately
 * weaker configuration the CI eval gate must reject.
 *
 * @param chunkMaxWords         words per chunk at most
 * @param chunkOverlapSentences sentences repeated at the start of the next chunk of the same section
 * @param candidates            hits each ranker returns before fusion
 * @param rrfK                  the k of Reciprocal Rank Fusion
 * @param askK                  chunks retrieved for an answer (returned as {@code retrieval}; citations must name one)
 * @param answerTopN            how many of those the evidence gate looks at and the generator sees
 * @param minSupport            idf-weighted support the best of the top chunks needs, else NO_EVIDENCE
 * @param citationSupport       share of a sentence's terms a cited chunk must contain
 * @param citationCheck         remove unsupported sentences (off only in the degraded configuration)
 * @param askMode               retrieval mode used by /v1/ask
 * @param generator             auto, extractive, misattributing, openai or anthropic
 * @author Animesh Kumar Dubey
 */
public record EngineSettings(
        int chunkMaxWords,
        int chunkOverlapSentences,
        int candidates,
        int rrfK,
        int askK,
        int answerTopN,
        double minSupport,
        double citationSupport,
        boolean citationCheck,
        RetrievalMode askMode,
        String generator) {

    public static EngineSettings defaults() {
        return new EngineSettings(160, 1, 50, 60, 5, 3, 0.5, 0.6, true, RetrievalMode.HYBRID, "auto");
    }

    /**
     * Lexical retrieval only, a generator that misattributes citations, and no citation check: what the CI gate
     * must fail.
     */
    public static EngineSettings degraded() {
        return defaults().with(RetrievalMode.BM25, "misattributing", false);
    }

    public EngineSettings with(RetrievalMode mode, String generatorName, boolean check) {
        return new EngineSettings(chunkMaxWords, chunkOverlapSentences, candidates, rrfK, askK, answerTopN,
                minSupport, citationSupport, check, mode, generatorName);
    }

    public static EngineSettings named(String name) {
        return switch (name == null ? "default" : name) {
            // "good" is the Python build's name for the same configuration, accepted for command-line parity.
            case "default", "good" -> defaults();
            case "degraded" -> degraded();
            default -> throw new IllegalArgumentException("config must be default (good) or degraded, got '" + name + "'");
        };
    }
}
