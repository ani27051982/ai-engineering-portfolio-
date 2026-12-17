package dev.akdubey.regrag.pipeline;

import dev.akdubey.regrag.answer.AnswerGenerator;
import dev.akdubey.regrag.answer.AnswerSentence;
import dev.akdubey.regrag.answer.Generated;
import dev.akdubey.regrag.citation.CitationChecker;
import dev.akdubey.regrag.citation.SentenceCheck;
import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.Chunker;
import dev.akdubey.regrag.corpus.Corpus;
import dev.akdubey.regrag.corpus.CorpusDocument;
import dev.akdubey.regrag.policy.AdviceDetector;
import dev.akdubey.regrag.policy.PiiDetector;
import dev.akdubey.regrag.policy.RefusalReason;
import dev.akdubey.regrag.policy.ScopeGuard;
import dev.akdubey.regrag.retrieval.ChunkIndex;
import dev.akdubey.regrag.retrieval.Embedder;
import dev.akdubey.regrag.retrieval.HybridRetriever;
import dev.akdubey.regrag.retrieval.InMemoryChunkIndex;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import dev.akdubey.regrag.text.Tokenizer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.HexFormat;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The retrieval and answer pipeline without Spring, so the API, the eval CLI and the tests run the same code.
 *
 * <p>{@link #ask} runs the checks of {@code data/SPEC.md} in order; the first that fires decides the refusal:
 * personal data, professional advice, scope, then retrieval in the versions in force on {@code asOf}, the evidence
 * gate (idf-weighted support of the best of the top {@code answerTopN} chunks), generation, and the citation check.
 *
 * @author Animesh Kumar Dubey
 */
public final class RagEngine {

    private static final Logger log = LoggerFactory.getLogger(RagEngine.class);

    private final EngineSettings settings;
    private final Embedder embedder;
    private final ChunkIndex index;
    /** Always present: idf and support statistics; also the ranking index when no Postgres index is configured. */
    private final InMemoryChunkIndex stats;
    private final AnswerGenerator generator;
    private final EmbeddingCache embeddingCache;
    private final Clock clock;
    private final PiiDetector pii = new PiiDetector();
    private final AdviceDetector advice = new AdviceDetector();
    private final ScopeGuard scope = new ScopeGuard();
    private final CitationChecker checker;
    private final HybridRetriever retriever;
    private volatile Corpus corpus;

    public RagEngine(EngineSettings settings, Embedder embedder, ChunkIndex index, AnswerGenerator generator,
            EmbeddingCache embeddingCache, Clock clock) {
        this.settings = settings;
        this.embedder = embedder;
        this.index = index;
        this.stats = index instanceof InMemoryChunkIndex mem ? mem : new InMemoryChunkIndex();
        this.generator = generator;
        this.embeddingCache = embeddingCache;
        this.clock = clock;
        this.checker = new CitationChecker(settings.citationSupport());
        this.retriever = new HybridRetriever(index, this::queryVector, settings.candidates(), settings.rrfK());
    }

    /** Builds the corpus from the documents, embeds every chunk and rebuilds the index. */
    public synchronized Corpus load(List<CorpusDocument> documents) {
        long start = System.nanoTime();
        Corpus c = new Corpus(documents, new Chunker(settings.chunkMaxWords(), settings.chunkOverlapSentences()));
        List<Chunk> chunks = c.chunks();
        List<float[]> vectors = embedder.embedAll(chunks.stream().map(Chunk::indexText).toList());
        Map<String, float[]> byId = new LinkedHashMap<>();
        for (int i = 0; i < chunks.size(); i++) {
            byId.put(chunks.get(i).chunkId(), vectors.get(i));
        }
        index.rebuild(c, byId);
        if (stats != index) {
            stats.rebuild(c, byId);
        }
        this.corpus = c;
        log.info("index rebuilt: index={} documents={} chunks={} corpus_version={} embedder={} took_ms={}",
                index.name(), c.documents().size(), chunks.size(), c.version(), embedder.name(),
                (System.nanoTime() - start) / 1_000_000);
        return c;
    }

    public Corpus corpus() {
        Corpus c = corpus;
        if (c == null) {
            throw new IllegalStateException("no corpus loaded");
        }
        return c;
    }

    public boolean ready() {
        return corpus != null;
    }

    public EngineSettings settings() {
        return settings;
    }

    public Embedder embedder() {
        return embedder;
    }

    public AnswerGenerator generator() {
        return generator;
    }

    public ChunkIndex index() {
        return index;
    }

    public LocalDate today() {
        return LocalDate.now(clock);
    }

    public PiiDetector piiDetector() {
        return pii;
    }

    public List<RankedChunk> search(String query, RetrievalMode mode, int k, LocalDate asOf) {
        Corpus c = corpus();
        Set<String> versions = c.versionsInForce(asOf == null ? today() : asOf);
        return retriever.search(c, query, mode, k, versions);
    }

    public AskOutcome ask(String question, LocalDate asOf) {
        Corpus c = corpus();
        LocalDate date = asOf == null ? today() : asOf;
        String q = question.strip();
        PiiDetector.Finding finding = pii.detect(q);
        if (finding.found()) {
            // The question is never retrieved on, logged or stored in clear: only the redacted copy travels on.
            return refusal(RefusalReason.PII_DETECTED, "found " + String.join(", ", finding.kinds()), List.of(),
                    List.of(), date, c, finding.redacted(), finding.kinds());
        }
        if (advice.requiresAdvice(q)) {
            return refusal(RefusalReason.REQUIRES_PROFESSIONAL_ADVICE, null, List.of(), List.of(), date, c, q,
                    List.of());
        }
        if (!scope.inScope(q)) {
            return refusal(RefusalReason.OUT_OF_SCOPE, "no term of the regulated payments lexicon", List.of(),
                    List.of(), date, c, q, List.of());
        }
        Set<String> versions = c.versionsInForce(date);
        List<RankedChunk> retrieval = retriever.search(c, q, settings.askMode(), settings.askK(), versions);
        List<RankedChunk> top = retrieval.subList(0, Math.min(settings.answerTopN(), retrieval.size()));
        double best = 0;
        for (RankedChunk r : top) {
            best = Math.max(best, stats.support(q, r.chunk().chunkId(), versions));
        }
        if (top.isEmpty() || best < settings.minSupport()) {
            return refusal(RefusalReason.NO_EVIDENCE, "best support " + round(best) + " is below "
                    + settings.minSupport(), retrieval, List.of(), date, c, q, List.of());
        }
        InMemoryChunkIndex.View view = stats.view(versions);
        Generated generated = generator.generate(q, top, t -> view.bm25().idf(t));
        if (generated.refusal() != null) {
            return refusal(generated.refusal(), generated.detail(), retrieval, List.of(), date, c, q, List.of());
        }
        List<SentenceCheck> checked = checker.check(generated.sentences(), retrieval);
        List<SentenceCheck> kept = settings.citationCheck()
                ? checked.stream().filter(SentenceCheck::supported).toList()
                : checked;
        if (kept.size() < checked.size()) {
            log.info("citation check removed sentences: removed={} of={} issues={}", checked.size() - kept.size(),
                    checked.size(), checked.stream().filter(s -> !s.supported()).map(SentenceCheck::issue).toList());
        }
        if (kept.isEmpty()) {
            return refusal(RefusalReason.UNSUPPORTED_ANSWER, "no sentence passed the citation check", retrieval,
                    checked, date, c, q, List.of());
        }
        Map<String, Chunk> byId = retrieval.stream().collect(Collectors.toMap(r -> r.chunk().chunkId(),
                RankedChunk::chunk, (a, b) -> a, LinkedHashMap::new));
        Map<String, Citation> citations = new LinkedHashMap<>();
        List<String> rendered = new ArrayList<>();
        for (SentenceCheck s : kept) {
            List<String> ids = s.supported() ? s.supportingChunkIds() : s.validChunkIds();
            for (String id : ids) {
                Chunk chunk = byId.get(id);
                citations.computeIfAbsent(id, k -> new Citation(chunk.docId(), chunk.version(), chunk.section(), id,
                        CitationChecker.bestQuote(s.text(), chunk.text())));
            }
            rendered.add(new AnswerSentence(s.text(), s.markers()).render());
        }
        log.info("answered: sentences={} citations={} generator={} mode={}", kept.size(), citations.size(),
                generator.name(), settings.askMode().wire());
        return new AskOutcome(String.join(" ", rendered), List.copyOf(citations.values()), false, null, null,
                retrieval, checked, kept, generator.name(), date, c.version(), q, List.of());
    }

    private AskOutcome refusal(RefusalReason reason, String detail, List<RankedChunk> retrieval,
            List<SentenceCheck> draft, LocalDate date, Corpus c, String auditQuestion, List<String> piiKinds) {
        log.info("refused: reason={}{}", reason, detail == null ? "" : " detail=\"" + detail + "\"");
        return new AskOutcome(reason.message(), List.of(), true, reason, detail, retrieval, draft, List.of(),
                generator.name(), date, c.version(), auditQuestion, piiKinds);
    }

    private float[] queryVector(String query) {
        String key = embedder.name() + ":" + sha256(Tokenizer.normaliseQuestion(query));
        float[] cached = embeddingCache.get(key);
        if (cached != null && cached.length == embedder.dimensions()) {
            return cached;
        }
        float[] v = embedder.embed(query);
        embeddingCache.put(key, v);
        return v;
    }

    public static String sha256(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static double round(double v) {
        return Math.round(v * 1000) / 1000.0;
    }
}
