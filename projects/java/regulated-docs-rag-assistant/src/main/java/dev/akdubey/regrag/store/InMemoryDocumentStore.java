package dev.akdubey.regrag.store;

import dev.akdubey.regrag.corpus.CorpusDocument;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Offline document store: a map of {@code doc_id:version} to document, lost on restart.
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryDocumentStore implements DocumentStore {

    private final Map<String, CorpusDocument> documents = new LinkedHashMap<>();

    @Override
    public synchronized List<CorpusDocument> loadAll() {
        return new ArrayList<>(documents.values());
    }

    @Override
    public synchronized void replaceAll(List<CorpusDocument> docs) {
        documents.clear();
        docs.forEach(d -> documents.put(d.meta().versionKey(), d));
    }

    @Override
    public synchronized void upsert(CorpusDocument document) {
        documents.put(document.meta().versionKey(), document);
    }

    @Override
    public String name() {
        return "in-memory";
    }
}
