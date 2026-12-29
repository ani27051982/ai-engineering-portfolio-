package dev.akdubey.regrag.store;

import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.CorpusDocument;
import java.util.List;
import java.util.Map;

/**
 * Where ingested document versions are kept. In memory by default (the corpus folder is re-read on start); with
 * Postgres the {@code documents} table is the system of record, shared by every replica, and the service rebuilds its
 * index from it. Nothing here removes a version: an ingest adds or replaces the versions it names.
 *
 * @author Animesh Kumar Dubey
 */
public interface DocumentStore {

    /**
     * What the store holds at one moment.
     *
     * @param content  changes whenever a document version is added or replaced
     * @param complete false when a version has no search rows, so they must be written again
     */
    record Revision(String content, boolean complete) {
    }

    /**
     * Every stored version, read together with its revision.
     *
     * @param vectors chunk id to vector for the in-memory index; empty when Postgres ranks
     */
    record Stored(List<CorpusDocument> documents, Map<String, float[]> vectors, Revision revision) {
    }

    /** Everything stored, with no documents when nothing was ingested yet. */
    Stored load();

    /** A cheap read, done before every question, that tells whether another replica changed the corpus. */
    Revision revision();

    /** Adds or replaces these versions with their chunks and vectors, all or nothing. Other versions stay. */
    void upsert(List<CorpusDocument> documents, List<Chunk> chunks, Map<String, float[]> vectors);

    /**
     * Writes the search rows of the whole corpus again (another embedder, other chunk settings, or missing rows).
     *
     * @return false, with nothing written, when the documents are no longer those of {@code expected}
     */
    boolean replaceSearchRows(Revision expected, List<Chunk> chunks, Map<String, float[]> vectors);

    String name();
}
