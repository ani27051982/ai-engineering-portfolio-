package dev.akdubey.regrag.store;

import dev.akdubey.regrag.corpus.CorpusDocument;
import dev.akdubey.regrag.corpus.MarkdownDocumentParser;
import java.sql.Date;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Postgres document store: one row per version with the markdown as ingested, so the index can be rebuilt from
 * the database alone (the chunks table is rewritten by {@link PgChunkIndex}).
 *
 * @author Animesh Kumar Dubey
 */
public final class JdbcDocumentStore implements DocumentStore {

    private final JdbcTemplate jdbc;

    public JdbcDocumentStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<CorpusDocument> loadAll() {
        return jdbc.query("SELECT source_text, source_file FROM documents ORDER BY doc_id, effective_date, version",
                (rs, i) -> MarkdownDocumentParser.parse(rs.getString(1), rs.getString(2)));
    }

    @Override
    public void replaceAll(List<CorpusDocument> documents) {
        // Chunks go with their documents (ON DELETE CASCADE); PgChunkIndex.rebuild writes them back.
        jdbc.update("DELETE FROM documents");
        documents.forEach(this::upsert);
    }

    @Override
    public void upsert(CorpusDocument d) {
        var m = d.meta();
        jdbc.update("""
                INSERT INTO documents (doc_id, version, title, effective_date, owner, supersedes, source_file, sha256,
                                       source_text)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (doc_id, version) DO UPDATE SET title = EXCLUDED.title,
                    effective_date = EXCLUDED.effective_date, owner = EXCLUDED.owner, supersedes = EXCLUDED.supersedes,
                    source_file = EXCLUDED.source_file, sha256 = EXCLUDED.sha256, source_text = EXCLUDED.source_text,
                    ingested_at = now()
                """, m.docId(), m.version(), m.title(), Date.valueOf(m.effectiveDate()), m.owner(), m.supersedes(),
                m.sourceFile(), d.sha256(), d.markdown());
    }

    @Override
    public String name() {
        return "postgres";
    }
}
