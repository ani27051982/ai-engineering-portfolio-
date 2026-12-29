package dev.akdubey.regrag.store;

import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.CorpusDocument;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Offline document store: a map of {@code doc_id:version} to document and the vectors of its chunks, lost on restart.
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryDocumentStore implements DocumentStore {

    private final Map<String, CorpusDocument> documents = new LinkedHashMap<>();
    private final Map<String, float[]> vectors = new HashMap<>();
    private long changes;

    @Override
    public synchronized Stored load() {
        return new Stored(new ArrayList<>(documents.values()), new HashMap<>(vectors), revision());
    }

    @Override
    public synchronized Revision revision() {
        return new Revision(Long.toString(changes), true);
    }

    @Override
    public synchronized void upsert(List<CorpusDocument> docs, List<Chunk> chunks, Map<String, float[]> newVectors) {
        for (CorpusDocument d : docs) {
            String key = d.meta().versionKey();
            vectors.keySet().removeIf(id -> id.startsWith(key + ":"));
            documents.put(key, d);
        }
        vectors.putAll(newVectors);
        changes++;
    }

    @Override
    public synchronized boolean replaceSearchRows(Revision expected, List<Chunk> chunks,
            Map<String, float[]> newVectors) {
        if (!expected.equals(revision())) {
            return false;
        }
        vectors.clear();
        vectors.putAll(newVectors);
        return true;
    }

    @Override
    public String name() {
        return "in-memory";
    }
}
