package dev.akdubey.regrag.retrieval;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Okapi BM25 written by hand over one chunk set (the chunks in force on a date), k1 = 1.2 and b = 0.75, with the
 * Lucene style idf {@code ln(1 + (N - df + 0.5) / (df + 0.5))}, which is never negative. N and df count only the
 * chunks of this set, as the shared specification says, so the Java and Python builds score identically.
 *
 * <p>Also computes the idf-weighted <em>support</em> of a chunk for a question, which the evidence gate and the
 * stand-in generator use.
 *
 * @author Animesh Kumar Dubey
 */
public final class Bm25Index {

    public static final double K1 = 1.2;
    public static final double B = 0.75;

    private record Posting(int doc, int tf) {
    }

    private final double k1;
    private final double b;
    private final List<String> ids = new ArrayList<>();
    private final List<Integer> lengths = new ArrayList<>();
    private final Map<String, List<Posting>> postings = new HashMap<>();
    private final double averageLength;

    /** @param termsById chunk id to its terms in order (repeats count for tf), in a stable order */
    public Bm25Index(Map<String, List<String>> termsById, double k1, double b) {
        this.k1 = k1;
        this.b = b;
        termsById.forEach((id, terms) -> {
            int doc = ids.size();
            ids.add(id);
            lengths.add(terms.size());
            Map<String, Integer> tf = new HashMap<>();
            terms.forEach(t -> tf.merge(t, 1, Integer::sum));
            tf.forEach((t, n) -> postings.computeIfAbsent(t, k -> new ArrayList<>()).add(new Posting(doc, n)));
        });
        averageLength = lengths.stream().mapToInt(Integer::intValue).average().orElse(0);
    }

    public Bm25Index(Map<String, List<String>> termsById) {
        this(termsById, K1, B);
    }

    public int size() {
        return ids.size();
    }

    public double idf(String term) {
        int df = postings.getOrDefault(term, List.of()).size();
        return Math.log(1 + (ids.size() - df + 0.5) / (df + 0.5));
    }

    /** Chunks with a positive score, best first, ties broken by chunk id so both builds rank identically. */
    public List<Scored> search(Collection<String> queryTerms, int limit) {
        double[] scores = new double[ids.size()];
        // Each distinct query term counts once: repeating a word in the question does not double its weight.
        for (String term : new LinkedHashSet<>(queryTerms)) {
            List<Posting> list = postings.get(term);
            if (list == null) {
                continue;
            }
            double idf = idf(term);
            for (Posting p : list) {
                double norm = k1 * (1 - b + b * lengths.get(p.doc()) / averageLength);
                scores[p.doc()] += idf * p.tf() * (k1 + 1) / (p.tf() + norm);
            }
        }
        List<Scored> out = new ArrayList<>();
        for (int i = 0; i < scores.length; i++) {
            if (scores[i] > 0) {
                out.add(new Scored(ids.get(i), scores[i]));
            }
        }
        out.sort(Comparator.comparingDouble(Scored::score).reversed().thenComparing(Scored::chunkId));
        return out.size() > limit ? List.copyOf(out.subList(0, limit)) : out;
    }

    /**
     * Idf-weighted share of the question's distinct terms (question words excluded, see {@link
     * dev.akdubey.regrag.text.QuestionWords}) found in {@code chunkTerms}. A term no chunk contains
     * gets the largest idf, so a question about something the documents do not cover ("CCTV footage") cannot
     * pass on its generic words ("retention period") alone.
     */
    public double support(Collection<String> queryTerms, Set<String> chunkTerms) {
        double total = 0;
        double covered = 0;
        for (String t : new LinkedHashSet<>(queryTerms)) {
            if (dev.akdubey.regrag.text.QuestionWords.contains(t)) {
                continue;
            }
            double w = idf(t);
            total += w;
            if (chunkTerms.contains(t)) {
                covered += w;
            }
        }
        return total <= 0 ? 0 : covered / total;
    }
}
