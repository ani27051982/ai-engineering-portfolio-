package dev.akdubey.regrag.answer;

import dev.akdubey.regrag.retrieval.RankedChunk;
import java.util.List;
import java.util.function.ToDoubleFunction;

/**
 * Writes answer sentences with citation markers from the top retrieved chunks. Implementations:
 * {@link ExtractiveGenerator} (offline default, a labelled stand-in), {@link MisattributingGenerator} (the
 * degraded stand-in the eval gate must reject) and {@link LlmGenerator} over {@link OpenAiChat} or
 * {@link AnthropicChat}. Whatever they return goes through the citation checker before anyone sees it.
 *
 * @author Animesh Kumar Dubey
 */
public interface AnswerGenerator {

    String name();

    /** True for the deterministic offline generators, which are not language models. */
    boolean standIn();

    /**
     * @param hits the chunks the generator may use, best first
     * @param idf  idf weight of a term over the chunks in force (the stand-ins weigh question terms with it)
     */
    Generated generate(String question, List<RankedChunk> hits, ToDoubleFunction<String> idf);
}
