package dev.akdubey.regrag.retrieval;

import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.Corpus;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Runs a search in one of the three modes against a {@link ChunkIndex}. Each ranker returns its top
 * {@code candidates} (50 by default) among the versions in force; hybrid mode fuses the two lists with
 * {@link ReciprocalRankFusion} (k = 60) and keeps the top {@code k}.
 *
 * @author Animesh Kumar Dubey
 */
public final class HybridRetriever {

    private final ChunkIndex index;
    private final Function<String, float[]> queryEmbedder;
    private final int candidates;
    private final int rrfK;

    public HybridRetriever(ChunkIndex index, Function<String, float[]> queryEmbedder, int candidates, int rrfK) {
        this.index = index;
        this.queryEmbedder = queryEmbedder;
        this.candidates = candidates;
        this.rrfK = rrfK;
    }

    public List<RankedChunk> search(Corpus corpus, String query, RetrievalMode mode, int k, Set<String> versions) {
        // Each ranker returns at least k hits so a large k is never cut short by the candidate count.
        int limit = Math.max(candidates, k);
        List<Scored> lexical = mode == RetrievalMode.DENSE ? List.of()
                : index.lexical(query, versions, limit);
        List<Scored> dense = mode == RetrievalMode.BM25 ? List.of()
                : index.dense(queryEmbedder.apply(query), versions, limit);
        List<Scored> ranked = switch (mode) {
            case BM25 -> lexical;
            case DENSE -> dense;
            case HYBRID -> ReciprocalRankFusion.fuse(List.of(lexical, dense), rrfK);
        };
        Map<String, int[]> lexRank = positions(lexical);
        Map<String, int[]> denseRank = positions(dense);
        List<RankedChunk> out = new ArrayList<>();
        for (int i = 0; i < Math.min(k, ranked.size()); i++) {
            Scored s = ranked.get(i);
            Chunk chunk = corpus.chunk(s.chunkId());
            if (chunk == null) {
                continue; // index and corpus out of step during a rebuild: skip rather than fail
            }
            int[] l = lexRank.get(s.chunkId());
            int[] d = denseRank.get(s.chunkId());
            out.add(new RankedChunk(chunk, out.size() + 1, s.score(),
                    l == null ? null : l[0], l == null ? null : lexical.get(l[0] - 1).score(),
                    d == null ? null : d[0], d == null ? null : dense.get(d[0] - 1).score()));
        }
        return out;
    }

    private static Map<String, int[]> positions(List<Scored> list) {
        Map<String, int[]> out = new HashMap<>();
        for (int i = 0; i < list.size(); i++) {
            out.put(list.get(i).chunkId(), new int[] {i + 1});
        }
        return out;
    }
}
