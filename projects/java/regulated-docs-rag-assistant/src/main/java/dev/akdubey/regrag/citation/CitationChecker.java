package dev.akdubey.regrag.citation;

import dev.akdubey.regrag.answer.AnswerSentence;
import dev.akdubey.regrag.answer.Marker;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.text.Sentences;
import dev.akdubey.regrag.text.Tokenizer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Checks every answer sentence against the chunks it cites, as {@code data/SPEC.md} defines it. A marker is valid
 * only if it names the section of a chunk that was retrieved for this request (all {@code askK} of them, although the
 * model is shown only the best {@code answerTopN}). A sentence is supported by a valid chunk when at least
 * {@code threshold} (0.6) of the sentence's distinct terms occur in the chunk's text.
 *
 * <p>This is a lexical entailment heuristic, not a model: it accepts a verbatim or lightly reworded quote and
 * rejects a sentence that cites the wrong section, but it can be fooled by a sentence that reuses the chunk's words
 * to say something else. Unsupported sentences are removed by the pipeline.
 *
 * @author Animesh Kumar Dubey
 */
public final class CitationChecker {

    private final double threshold;

    public CitationChecker(double threshold) {
        this.threshold = threshold;
    }

    public double threshold() {
        return threshold;
    }

    public List<SentenceCheck> check(List<AnswerSentence> sentences, List<RankedChunk> retrieved) {
        Map<Marker, List<RankedChunk>> byMarker = new LinkedHashMap<>();
        for (RankedChunk h : retrieved) {
            byMarker.computeIfAbsent(new Marker(h.chunk().docId(), h.chunk().section()), k -> new ArrayList<>())
                    .add(h);
        }
        List<SentenceCheck> out = new ArrayList<>();
        for (AnswerSentence s : sentences) {
            if (s.markers().isEmpty()) {
                out.add(new SentenceCheck(s.text(), List.of(), false, List.of(), List.of(), 0, "no_citation"));
                continue;
            }
            List<String> valid = new ArrayList<>();
            List<String> supporting = new ArrayList<>();
            double best = 0;
            for (Marker m : s.markers()) {
                for (RankedChunk h : byMarker.getOrDefault(m, List.of())) {
                    valid.add(h.chunk().chunkId());
                    double ov = overlap(s.text(), h.chunk().text());
                    best = Math.max(best, ov);
                    if (ov >= threshold) {
                        supporting.add(h.chunk().chunkId());
                    }
                }
            }
            String issue = valid.isEmpty() ? "citation_not_retrieved" : supporting.isEmpty() ? "not_supported" : null;
            out.add(new SentenceCheck(s.text(), s.markers(), !supporting.isEmpty(), valid, supporting, best, issue));
        }
        return out;
    }

    /** Share of the sentence's distinct terms that occur in the chunk text. */
    public static double overlap(String sentence, String chunkText) {
        Set<String> terms = new HashSet<>(Tokenizer.terms(sentence));
        if (terms.isEmpty()) {
            return 0;
        }
        Set<String> chunkTerms = new HashSet<>(Tokenizer.terms(chunkText));
        return terms.stream().filter(chunkTerms::contains).count() / (double) terms.size();
    }

    /** The chunk sentence that shares the most terms with the answer sentence (shorter wins a tie). */
    public static String bestQuote(String sentence, String chunkText) {
        List<String> sentences = Sentences.split(chunkText);
        if (sentences.isEmpty()) {
            sentences = List.of(chunkText);
        }
        Set<String> target = new HashSet<>(Tokenizer.terms(sentence));
        String best = null;
        long bestOverlap = -1;
        for (String c : sentences) {
            long overlap = Tokenizer.terms(c).stream().distinct().filter(target::contains).count();
            if (overlap > bestOverlap || overlap == bestOverlap && c.length() < best.length()) {
                best = c;
                bestOverlap = overlap;
            }
        }
        return best;
    }
}
