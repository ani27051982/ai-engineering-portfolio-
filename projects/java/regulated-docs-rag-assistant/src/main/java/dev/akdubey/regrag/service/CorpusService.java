package dev.akdubey.regrag.service;

import dev.akdubey.regrag.config.RegragProperties;
import dev.akdubey.regrag.corpus.Corpus;
import dev.akdubey.regrag.corpus.CorpusDocument;
import dev.akdubey.regrag.corpus.CorpusLoader;
import dev.akdubey.regrag.corpus.DocumentMeta;
import dev.akdubey.regrag.corpus.MarkdownDocumentParser;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.store.DocumentStore;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Service;

/**
 * Owns the corpus lifecycle: on start the index is built from the document store (Postgres, when it holds
 * documents) or else from the corpus folder; {@code POST /v1/ingest} re-reads the folder or adds one uploaded
 * document version. Every change rebuilds the whole index (a few hundred chunks take milliseconds).
 *
 * @author Animesh Kumar Dubey
 */
@Service
public class CorpusService implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(CorpusService.class);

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

    public CorpusService(RagEngine engine, DocumentStore store, RegragProperties props) {
        this.engine = engine;
        this.store = store;
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        List<CorpusDocument> stored = store.loadAll();
        if (stored.isEmpty()) {
            log.info("document store empty, ingesting corpus folder: store={} folder={}", store.name(),
                    props.corpusDir());
            reindexFolder();
        } else {
            Corpus c = engine.load(stored);
            log.info("index built from document store: store={} documents={} chunks={}", store.name(),
                    c.documents().size(), c.chunks().size());
        }
    }

    public synchronized IngestResult reindexFolder() {
        List<CorpusDocument> docs = CorpusLoader.loadFolder(Path.of(props.corpusDir()));
        // Documents first: with Postgres the chunks the index writes reference them.
        store.replaceAll(docs);
        return result(engine.load(docs));
    }

    public synchronized IngestResult upload(String markdown, String fileName) {
        CorpusDocument doc = MarkdownDocumentParser.parse(markdown, fileName == null ? "upload.md" : fileName);
        Map<String, CorpusDocument> all = new LinkedHashMap<>();
        engine.corpus().documents().forEach(d -> all.put(d.meta().versionKey(), d));
        all.put(doc.meta().versionKey(), doc);
        store.upsert(doc);
        Corpus c = engine.load(new ArrayList<>(all.values()));
        log.info("document uploaded: doc_id={} version={} sections={}", doc.meta().docId(), doc.meta().version(),
                doc.sections().size());
        return result(c);
    }

    public List<DocumentView> documents(LocalDate asOf) {
        Corpus c = engine.corpus();
        LocalDate date = asOf == null ? engine.today() : asOf;
        Set<String> inForce = c.versionsInForce(date);
        Map<String, String> supersededBy = new LinkedHashMap<>();
        c.documents().forEach(d -> {
            if (d.meta().supersedes() != null) {
                supersededBy.put(d.meta().supersedes(), d.meta().versionKey());
            }
        });
        return c.documents().stream().map(d -> {
            DocumentMeta m = d.meta();
            int chunks = (int) c.chunks().stream().filter(ch -> ch.versionKey().equals(m.versionKey())).count();
            return new DocumentView(m.docId(), m.version(), m.title(), m.effectiveDate(), m.owner(), m.supersedes(),
                    supersededBy.get(m.versionKey()), inForce.contains(m.versionKey()), d.sections().size(), chunks,
                    m.sourceFile());
        }).toList();
    }

    private static IngestResult result(Corpus c) {
        return new IngestResult(c.documents().size(), c.chunks().size(), c.version(),
                c.documents().stream().map(d -> d.meta().versionKey()).toList());
    }
}
