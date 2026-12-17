package dev.akdubey.regrag.store;

import dev.akdubey.regrag.corpus.CorpusDocument;
import java.util.List;

/**
 * Where ingested document versions are kept. In memory by default (the corpus folder is re-read on start); with
 * Postgres the {@code documents} table is the system of record and the service rebuilds its index from it.
 *
 * @author Animesh Kumar Dubey
 */
public interface DocumentStore {

    /** Every stored document version, empty when nothing was ingested yet. */
    List<CorpusDocument> loadAll();

    /** Replaces the stored set with these versions. */
    void replaceAll(List<CorpusDocument> documents);

    /** Adds or replaces one version (an upload). */
    void upsert(CorpusDocument document);

    String name();
}
