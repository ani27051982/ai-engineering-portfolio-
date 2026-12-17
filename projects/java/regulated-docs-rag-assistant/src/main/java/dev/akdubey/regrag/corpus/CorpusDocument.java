package dev.akdubey.regrag.corpus;

import java.util.List;

/**
 * A parsed document version: its front matter, its numbered sections in document order and the SHA-256 of
 * the source text (part of the corpus version, so any edit invalidates cached answers), and the markdown itself
 * (kept so Postgres can store it and rebuild the index from the database alone).
 *
 * @author Animesh Kumar Dubey
 */
public record CorpusDocument(DocumentMeta meta, List<Section> sections, String sha256, String markdown) {

    public CorpusDocument {
        sections = List.copyOf(sections);
    }
}
