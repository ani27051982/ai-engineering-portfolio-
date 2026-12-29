package dev.akdubey.regrag.retrieval;

import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.Corpus;
import dev.akdubey.regrag.text.Tokenizer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The offline index: every chunk of every version with its terms and vector, and one {@link View} per set of
 * versions in force (built on first use and cached), holding a {@link Bm25Index} over just those chunks. So
 * superseded versions stay indexed but are invisible unless a historical {@code as_of} date asks for them, and
 * BM25 statistics are those of the chunk set actually searched. A corpus of a few hundred chunks needs nothing
 * smarter than an exact cosine scan. Rebuilt as a whole and swapped atomically.
 *
 * <p>The engine also uses it for idf weights and chunk support when Postgres does the ranking.
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryChunkIndex implements ChunkIndex {

    /** The in-force chunk set for one combination of versions. */
    public record View(List<String> ids, Bm25Index bm25, Map<String, Set<String>> termSets) {
    }

    private record State(Map<String, Chunk> chunks, Map<String, List<String>> terms, Map<String, float[]> vectors,
            Map<Set<String>, View> views) {
    }

    private volatile State state = new State(Map.of(), Map.of(), Map.of(), new ConcurrentHashMap<>());

    /** Replaces the whole index with the corpus's chunks and their vectors (chunk id to vector). */
    public void rebuild(Corpus corpus, Map<String, float[]> vectors) {
        Map<String, Chunk> chunks = new LinkedHashMap<>();
        Map<String, List<String>> terms = new LinkedHashMap<>();
        for (Chunk c : corpus.chunks()) {
            chunks.put(c.chunkId(), c);
            terms.put(c.chunkId(), Tokenizer.terms(c.indexText()));
        }
        state = new State(chunks, terms, Map.copyOf(vectors), new ConcurrentHashMap<>());
    }

    /** The BM25 view over the chunks of {@code versions}, chunk ids sorted ascending. */
    public View view(Set<String> versions) {
        return view(state, versions);
    }

    private static View view(State s, Set<String> versions) {
        return s.views().computeIfAbsent(Set.copyOf(versions), key -> {
            Map<String, List<String>> selected = new TreeMap<>();
            Map<String, Set<String>> sets = new LinkedHashMap<>();
            s.chunks().forEach((id, c) -> {
                if (key.contains(c.versionKey())) {
                    selected.put(id, s.terms().get(id));
                    sets.put(id, new HashSet<>(s.terms().get(id)));
                }
            });
            return new View(List.copyOf(selected.keySet()), new Bm25Index(selected), sets);
        });
    }

    @Override
    public List<Scored> lexical(String query, Set<String> allowedVersions, int limit) {
        return view(allowedVersions).bm25().search(Tokenizer.terms(query), limit);
    }

    /** Cosine scan; only positive similarities count as a hit, as in the Python build. */
    @Override
    public List<Scored> dense(float[] queryVector, Set<String> allowedVersions, int limit) {
        State s = state;
        List<Scored> out = new ArrayList<>();
        for (String id : view(s, allowedVersions).ids()) {
            double sim = Embedder.dot(queryVector, s.vectors().get(id));
            if (sim > 0) {
                out.add(new Scored(id, sim));
            }
        }
        out.sort(Comparator.comparingDouble(Scored::score).reversed().thenComparing(Scored::chunkId));
        return out.size() > limit ? List.copyOf(out.subList(0, limit)) : out;
    }

    /** Idf-weighted support of a chunk for a question, with the statistics of the versions in force. */
    public double support(String question, String chunkId, Set<String> versions) {
        View v = view(versions);
        Set<String> terms = v.termSets().get(chunkId);
        if (terms == null) {
            List<String> t = state.terms().get(chunkId);
            terms = t == null ? Set.of() : new HashSet<>(t);
        }
        return v.bm25().support(Tokenizer.terms(question), terms);
    }

    public int size() {
        return state.chunks().size();
    }

    @Override
    public String name() {
        return "in-memory";
    }
}
