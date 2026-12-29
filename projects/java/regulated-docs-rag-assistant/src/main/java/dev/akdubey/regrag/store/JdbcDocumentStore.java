package dev.akdubey.regrag.store;

import com.pgvector.PGvector;
import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.CorpusDocument;
import dev.akdubey.regrag.corpus.MarkdownDocumentParser;
import java.sql.Date;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres document store: one row per version with the markdown as ingested, so the index can be rebuilt from
 * the database alone, and the {@code chunks} rows that {@link PgChunkIndex} ranks. A version and its chunks change in
 * one transaction, and every corpus change takes the same advisory lock, so replicas cannot undo each other's uploads.
 *
 * @author Animesh Kumar Dubey
 */
public final class JdbcDocumentStore implements DocumentStore {

    private static final Logger log = LoggerFactory.getLogger(JdbcDocumentStore.class);
    /** Any fixed number: the advisory lock that orders corpus changes in this database. */
    private static final long CORPUS_LOCK = 0x7265677261674aL;
    /** Rows per statement: one statement for a large corpus would run into the query time limit. */
    private static final int BATCH = 100;

    /**
     * The content hash of every version, so that it also changes for a write of the previous release, and whether each
     * version has search rows (the previous release could drop those of another replica's upload).
     */
    private static final String REVISION = """
            SELECT coalesce(md5(string_agg(d.doc_id || ':' || d.version || '=' || d.sha256, ';'
                                           ORDER BY d.doc_id, d.version)), ''),
                   coalesce(bool_and(EXISTS (SELECT 1 FROM chunks c
                                             WHERE c.doc_id = d.doc_id AND c.version = d.version)), true)
            FROM documents d
            """;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final TransactionTemplate snapshot;
    private final Duration lockWait;

    public JdbcDocumentStore(JdbcTemplate jdbc, TransactionTemplate tx) {
        this(jdbc, tx, Duration.ofSeconds(60));
    }

    /** @param lockWait how long a corpus change waits for another one before it gives up */
    public JdbcDocumentStore(JdbcTemplate jdbc, TransactionTemplate tx, Duration lockWait) {
        this.lockWait = lockWait;
        this.jdbc = jdbc;
        this.tx = tx;
        this.snapshot = new TransactionTemplate(tx.getTransactionManager());
        this.snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.snapshot.setReadOnly(true);
    }

    @Override
    public Stored load() {
        return snapshot.execute(status -> new Stored(
                jdbc.query("SELECT source_text, source_file FROM documents ORDER BY doc_id, effective_date, version",
                        (rs, i) -> MarkdownDocumentParser.parse(rs.getString(1), rs.getString(2))),
                Map.of(), revision()));
    }

    @Override
    public Revision revision() {
        return jdbc.queryForObject(REVISION, (rs, i) -> new Revision(rs.getString(1), rs.getBoolean(2)));
    }

    @Override
    public void upsert(List<CorpusDocument> documents, List<Chunk> chunks, Map<String, float[]> vectors) {
        tx.executeWithoutResult(status -> {
            lock();
            for (CorpusDocument d : documents) {
                upsert(d);
                jdbc.update("DELETE FROM chunks WHERE doc_id = ? AND version = ?", d.meta().docId(),
                        d.meta().version());
            }
            insertChunks(chunks, vectors);
        });
    }

    @Override
    public boolean replaceSearchRows(Revision expected, List<Chunk> chunks, Map<String, float[]> vectors) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            lock();
            if (!revision().content().equals(expected.content())) {
                return false;
            }
            jdbc.update("DELETE FROM chunks");
            insertChunks(chunks, vectors);
            return true;
        }));
    }

    /** Asks again and again: one statement that waits for a large rewrite would run into the query time limit. */
    private void lock() {
        long start = System.nanoTime();
        while (!Boolean.TRUE.equals(jdbc.queryForObject("SELECT pg_try_advisory_xact_lock(?)", Boolean.class,
                CORPUS_LOCK))) {
            if (System.nanoTime() - start > lockWait.toNanos()) {
                throw new CannotAcquireLockException("another replica has been changing the corpus for "
                        + lockWait.toSeconds() + " s");
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CannotAcquireLockException("interrupted while waiting for the corpus lock");
            }
        }
    }

    private void upsert(CorpusDocument d) {
        var m = d.meta();
        List<String> before = jdbc.queryForList("SELECT sha256 FROM documents WHERE doc_id = ? AND version = ?",
                String.class, m.docId(), m.version());
        if (!before.isEmpty() && !before.getFirst().equals(d.sha256())) {
            log.warn("text of a stored version replaced: version={} old_sha256={} new_sha256={}", m.versionKey(),
                    before.getFirst(), d.sha256());
        }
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

    private void insertChunks(List<Chunk> chunks, Map<String, float[]> vectors) {
        jdbc.batchUpdate("""
                INSERT INTO chunks (chunk_id, doc_id, version, section, n, title, heading, body, effective_date,
                                    embedding)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, chunks, BATCH, (ps, c) -> {
                    ps.setString(1, c.chunkId());
                    ps.setString(2, c.docId());
                    ps.setString(3, c.version());
                    ps.setString(4, c.section());
                    ps.setInt(5, c.n());
                    ps.setString(6, c.title());
                    ps.setString(7, c.sectionHeading());
                    ps.setString(8, c.text());
                    ps.setDate(9, Date.valueOf(c.effectiveDate()));
                    ps.setObject(10, new PGvector(vectors.get(c.chunkId())));
                });
    }

    @Override
    public String name() {
        return "postgres";
    }
}
