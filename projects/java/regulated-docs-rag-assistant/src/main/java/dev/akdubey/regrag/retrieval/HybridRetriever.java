package dev.akdubey.regrag.retrieval;

import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.Corpus;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs a search in one of the three modes against a {@link ChunkIndex}. Each ranker returns its top
 * {@code candidates} (50 by default) among the versions in force; hybrid mode fuses the two lists with
 * {@link ReciprocalRankFusion} (k = 60) and keeps the top {@code k}.
 *
 * @author Animesh Kumar Dubey
 */
public final class HybridRetriever {

    private static final Logger log = LoggerFactory.getLogger(HybridRetriever.class);

    /** What the response says when the embedding service failed and hybrid mode ranked by keywords only. */
    public static final String KEYWORDS_ONLY = "the embedding service failed, so the sections are ranked by keywords "
            + "only";

    /** The hits, and a note when they are not ranked the way the mode says (else null). */
    public record Result(List<RankedChunk> hits, String note) {
    }

    private final Function<String, float[]> queryEmbedder;
    private final int candidates;
    private final int rrfK;

    public HybridRetriever(Function<String, float[]> queryEmbedder, int candidates, int rrfK) {
        this.queryEmbedder = queryEmbedder;
        this.candidates = candidates;
        this.rrfK = rrfK;
    }

    /** @throws HttpEmbedder.EmbeddingException in dense mode when the embedding service fails */
    public Result search(ChunkIndex index, Corpus corpus, String query, RetrievalMode mode, int k,
            Set<String> versions) {
        // Each ranker returns at least k hits so a large k is never cut short by the candidate count.
        int limit = Math.max(candidates, k);
        List<Scored> lexical = mode == RetrievalMode.DENSE ? List.of()
                : index.lexical(query, versions, limit);
        String note = null;
        List<Scored> dense = List.of();
        if (mode != RetrievalMode.BM25) {
            float[] vector = null;
            try {
                vector = queryEmbedder.apply(query);
            } catch (HttpEmbedder.EmbeddingException e) {
                if (mode == RetrievalMode.DENSE) {
                    throw e;
                }
                log.warn("query not embedded, ranking by keywords only: error=\"{}\"", e.getMessage());
                note = KEYWORDS_ONLY;
            }
            dense = vector == null ? List.of() : index.dense(vector, versions, limit);
        }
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
        return new Result(out, note);
    }

    private static Map<String, int[]> positions(List<Scored> list) {
        Map<String, int[]> out = new HashMap<>();
        for (int i = 0; i < list.size(); i++) {
            out.put(list.get(i).chunkId(), new int[] {i + 1});
        }
        return out;
    }
}
