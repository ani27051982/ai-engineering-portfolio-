package dev.akdubey.regrag.answer;

import dev.akdubey.regrag.policy.RefusalReason;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.text.Sentences;
import dev.akdubey.regrag.text.Tokenizer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.ToDoubleFunction;

/**
 * The offline answer stand-in. It is not a language model: it copies, verbatim, the one or two sentences of the
 * top chunks that best cover the question's terms (idf weighted) and cites the chunk each came from. The second
 * sentence is taken only if it scores at least half of the best one and adds a question term the first did not
 * cover. Sentences are written in retrieval order. Same algorithm as the Python build.
 *
 * @author Animesh Kumar Dubey
 */
public class ExtractiveGenerator implements AnswerGenerator {

    /** One candidate sentence: its coverage score, where it sits, and which question terms it covers. */
    protected record Candidate(double score, int rank, int position, String sentence, RankedChunk hit,
            Set<String> covered) {
    }

    private final int maxSentences;
    private final double secondRatio;

    public ExtractiveGenerator(int maxSentences, double secondRatio) {
        this.maxSentences = maxSentences;
        this.secondRatio = secondRatio;
    }

    public ExtractiveGenerator() {
        this(2, 0.5);
    }

    @Override
    public String name() {
        return "extractive-stand-in";
    }

    @Override
    public boolean standIn() {
        return true;
    }

    @Override
    public Generated generate(String question, List<RankedChunk> hits, ToDoubleFunction<String> idf) {
        List<Candidate> picked = select(question, hits, idf);
        if (picked.isEmpty()) {
            return Generated.refuse(RefusalReason.NO_EVIDENCE, "no sentence in the top chunks covers the question");
        }
        return Generated.of(cite(picked, hits));
    }

    protected List<AnswerSentence> cite(List<Candidate> picked, List<RankedChunk> hits) {
        return picked.stream().map(c -> new AnswerSentence(c.sentence(),
                List.of(new Marker(c.hit().chunk().docId(), c.hit().chunk().section())))).toList();
    }

    List<Candidate> select(String question, List<RankedChunk> hits, ToDoubleFunction<String> idf) {
        List<String> qTerms = new ArrayList<>(new LinkedHashSet<>(Tokenizer.terms(question)));
        Map<String, Double> weights = new LinkedHashMap<>();
        qTerms.forEach(t -> weights.put(t, idf.applyAsDouble(t)));
        double sum = weights.values().stream().mapToDouble(Double::doubleValue).sum();
        double total = sum == 0 ? 1.0 : sum;
        List<Candidate> cands = new ArrayList<>();
        for (RankedChunk hit : hits) {
            List<String> sentences = Sentences.split(hit.chunk().text());
            for (int pos = 0; pos < sentences.size(); pos++) {
                Set<String> terms = new HashSet<>(Tokenizer.terms(sentences.get(pos)));
                Set<String> covered = new LinkedHashSet<>();
                double score = 0;
                for (String t : qTerms) {
                    if (terms.contains(t)) {
                        covered.add(t);
                        score += weights.get(t);
                    }
                }
                cands.add(new Candidate(score / total, hit.rank(), pos, sentences.get(pos), hit, covered));
            }
        }
        if (cands.isEmpty()) {
            return List.of();
        }
        cands.sort(Comparator.comparingDouble(Candidate::score).reversed()
                .thenComparingInt(Candidate::rank).thenComparingInt(Candidate::position));
        Candidate best = cands.getFirst();
        if (best.score() <= 0) {
            return List.of();
        }
        List<Candidate> chosen = new ArrayList<>(List.of(best));
        Set<String> seen = new HashSet<>(List.of(best.sentence()));
        Set<String> covered = new HashSet<>(best.covered());
        for (Candidate c : cands.subList(1, cands.size())) {
            if (chosen.size() >= maxSentences || c.score() < secondRatio * best.score()) {
                break;
            }
            // A second sentence must add a question term the first did not cover.
            if (seen.contains(c.sentence()) || covered.containsAll(c.covered())) {
                continue;
            }
            chosen.add(c);
            seen.add(c.sentence());
            covered.addAll(c.covered());
        }
        chosen.sort(Comparator.comparingInt(Candidate::rank).thenComparingInt(Candidate::position));
        return chosen;
    }
}
