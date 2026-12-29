package dev.akdubey.regrag.service;

import dev.akdubey.regrag.config.RegragProperties;
import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.Corpus;
import dev.akdubey.regrag.corpus.CorpusDocument;
import dev.akdubey.regrag.corpus.CorpusException;
import dev.akdubey.regrag.corpus.CorpusLoader;
import dev.akdubey.regrag.corpus.DocumentMeta;
import dev.akdubey.regrag.corpus.MarkdownDocumentParser;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.HttpEmbedder;
import dev.akdubey.regrag.store.DocumentStore;
import dev.akdubey.regrag.text.Texts;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Service;

/**
 * Owns the corpus lifecycle: on start the index is built from the document store (Postgres, when it holds
 * documents) or else from the corpus folder; {@code POST /v1/ingest} adds or replaces the folder's versions or one
 * uploaded version, and never removes another. With several replicas on one database, {@link #sync} rebuilds this
 * replica's index when another one changed the corpus.
 *
 * @author Animesh Kumar Dubey
 */
@Service
public class CorpusService implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(CorpusService.class);
    private static final Pattern SUPERSEDES = Pattern.compile("[a-z0-9][a-z0-9-]{1,79}:\\d+(?:\\.\\d+){0,2}");
    /** Versions and section numbers are part of Postgres index keys. */
    private static final int MAX_NUMBER_LENGTH = 40;
    static final Duration REPAIR_INTERVAL = Duration.ofMinutes(1);

    /** One document version as {@code GET /v1/documents} lists it. */
    public record DocumentView(String docId, String version, String title, LocalDate effectiveDate, String owner,
            String supersedes, String supersededBy, boolean inForce, int sections, int chunks, String sourceFile) {
    }

    /** The result of an ingest. */
    public record IngestResult(int documents, int chunks, String corpusVersion, List<String> versions) {
    }

    private final RagEngine engine;
    private final DocumentStore store;
    private final RegragProperties props;
    /** Orders ingests and reloads in this process. Not a monitor: a virtual thread that waits must not pin its carrier. */
    private final ReentrantLock lock = new ReentrantLock();
    /** What the current index was built from; set together with it, under the lock. */
    private volatile DocumentStore.Revision current;
    private volatile long repairAt;
    private final LongSupplier nanoTime;

    @Autowired
    public CorpusService(RagEngine engine, DocumentStore store, RegragProperties props) {
        this(engine, store, props, System::nanoTime);
    }

    CorpusService(RagEngine engine, DocumentStore store, RegragProperties props, LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.engine = engine;
        this.store = store;
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (store.load().documents().isEmpty()) {
            log.info("document store empty, ingesting corpus folder: store={} folder={}", store.name(),
                    props.corpusDir());
            reindexFolder();
            return;
        }
        Corpus c = locked(() -> reload(true));
        log.info("index built from document store: store={} documents={} chunks={}", store.name(),
                c.documents().size(), c.chunks().size());
        warnAboutFolderVersionsNotStored(c);
    }

    /** Adds or replaces the versions of the corpus folder; versions uploaded through the API stay. */
    public IngestResult reindexFolder() {
        return ingest(CorpusLoader.loadFolder(Path.of(props.corpusDir())));
    }

    /**
     * Adds or replaces one version.
     *
     * @throws RagEngine.NotReadyException before the first ingest: the start would take this one document for the
     *                                     whole corpus and never read the folder
     */
    public IngestResult upload(String markdown, String fileName) {
        engine.corpus();
        String source = fileName == null ? "upload.md" : fileName;
        IngestResult result;
        CorpusDocument doc;
        try {
            doc = MarkdownDocumentParser.parse(markdown, source);
            result = ingest(List.of(doc));
        } catch (CorpusException e) {
            // The file name is the caller's text, and an error never repeats the input.
            throw e.getMessage().startsWith(source + ": ")
                    ? new CorpusException("document" + e.getMessage().substring(source.length())) : e;
        }
        log.info("document uploaded: doc_id={} version={} sections={}", doc.meta().docId(), doc.meta().version(),
                doc.sections().size());
        return result;
    }

    private IngestResult ingest(List<CorpusDocument> docs) {
        Set<String> keys = new HashSet<>();
        for (CorpusDocument d : docs) {
            requireStorable(d);
            if (!keys.add(d.meta().versionKey())) {
                throw new CorpusException("duplicate document version " + d.meta().versionKey());
            }
        }
        // Embedded before anything is stored or locked: it may be slow or fail, and then nothing has changed.
        List<Chunk> chunks = engine.chunks(docs);
        Map<String, float[]> vectors = engine.embed(chunks);
        return result(locked(() -> {
            store.upsert(docs, chunks, vectors);
            return reload(false);
        }));
    }

    /**
     * Rebuilds the index when the stored corpus is no longer the one it was built from. Before the first ingest there
     * is nothing to build: the service is not ready, which is not the same as an empty corpus.
     */
    public void sync() {
        if (upToDate(store.revision()) || current == null && store.load().documents().isEmpty()) {
            return;
        }
        locked(() -> upToDate(store.revision()) ? engine.corpus() : reload(false));
    }

    /** Search rows that could not be written are tried again after a while, not before every question. */
    private boolean upToDate(DocumentStore.Revision stored) {
        return stored.equals(current) && (stored.complete() || nanoTime.getAsLong() - repairAt < 0);
    }

    private Corpus locked(Supplier<Corpus> work) {
        lock.lock();
        try {
            return work.get();
        } finally {
            lock.unlock();
        }
    }

    /**
     * @param rewriteSearchRows write every search row again: at start, because the embedder or the chunk settings may
     *                          have changed since they were written
     */
    private Corpus reload(boolean rewriteSearchRows) {
        DocumentStore.Stored stored = store.load();
        while (rewriteSearchRows || !stored.revision().complete()) {
            try {
                List<Chunk> chunks = engine.chunks(stored.documents());
                if (store.replaceSearchRows(stored.revision(), chunks, engine.embed(chunks))) {
                    stored = store.load();
                    break;
                }
            } catch (HttpEmbedder.EmbeddingException e) {
                if (rewriteSearchRows) {
                    throw e;
                }
                log.error("search rows are missing and could not be written, some sections cannot be found until the "
                        + "next try in {} s: {}", REPAIR_INTERVAL.toSeconds(), e.getMessage());
                repairAt = nanoTime.getAsLong() + REPAIR_INTERVAL.toNanos();
                break;
            }
            stored = store.load(); // another replica changed the documents meanwhile
        }
        Corpus c = engine.load(stored.documents(), stored.vectors());
        current = stored.revision();
        return c;
    }

    private void warnAboutFolderVersionsNotStored(Corpus c) {
        try {
            Set<String> stored = c.documents().stream().map(d -> d.meta().versionKey()).collect(Collectors.toSet());
            List<String> missing = CorpusLoader.loadFolder(Path.of(props.corpusDir())).stream()
                    .map(d -> d.meta().versionKey()).filter(k -> !stored.contains(k)).toList();
            if (!missing.isEmpty()) {
                log.warn("the corpus folder holds versions that are not in the store, POST /v1/ingest adds them: {}",
                        missing);
            }
        } catch (CorpusException e) {
            log.warn("corpus folder not checked: {}", e.getMessage());
        }
    }

    private static void requireStorable(CorpusDocument d) {
        DocumentMeta m = d.meta();
        String source = m.sourceFile();
        if (!Texts.storable(d.markdown())) {
            throw new CorpusException(source + ": the text holds a character that cannot be stored (NUL or half a "
                    + "surrogate pair)");
        }
        if (!Texts.supportedDate(m.effectiveDate())) {
            throw new CorpusException(source + ": effective_date must be in the years 1900 to 9999");
        }
        if (m.version().length() > MAX_NUMBER_LENGTH
                || d.sections().stream().anyMatch(s -> s.number().length() > MAX_NUMBER_LENGTH)) {
            throw new CorpusException(source + ": a version or section number is longer than " + MAX_NUMBER_LENGTH
                    + " characters");
        }
        if (m.supersedes() != null && !SUPERSEDES.matcher(m.supersedes()).matches()) {
            throw new CorpusException(source + ": supersedes must be empty or doc_id:version");
        }
    }

    public List<DocumentView> documents(LocalDate asOf) {
        sync();
        Corpus c = engine.corpus();
        LocalDate date = asOf == null ? engine.today() : asOf;
        Set<String> inForce = c.versionsInForce(date);
        Map<String, List<DocumentMeta>> replacements = c.replacements(date);
        return c.documents().stream().map(d -> {
            DocumentMeta m = d.meta();
            int chunks = (int) c.chunks().stream().filter(ch -> ch.versionKey().equals(m.versionKey())).count();
            // Only a version that has taken effect by that date replaces another one.
            List<String> by = replacements.getOrDefault(m.versionKey(), List.of()).stream()
                    .map(DocumentMeta::versionKey).toList();
            String supersededBy = by.stream().filter(inForce::contains).findFirst()
                    .orElse(by.isEmpty() ? null : by.getLast());
            return new DocumentView(m.docId(), m.version(), m.title(), m.effectiveDate(), m.owner(), m.supersedes(),
                    supersededBy, inForce.contains(m.versionKey()), d.sections().size(), chunks,
                    m.sourceFile());
        }).toList();
    }

    private static IngestResult result(Corpus c) {
        return new IngestResult(c.documents().size(), c.chunks().size(), c.version(),
                c.documents().stream().map(d -> d.meta().versionKey()).toList());
    }
}
