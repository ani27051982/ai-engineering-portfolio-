package dev.akdubey.regrag.web;

import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import dev.akdubey.regrag.service.AskResponse;
import dev.akdubey.regrag.service.AskService;
import dev.akdubey.regrag.service.CorpusService;
import dev.akdubey.regrag.service.EvalService;
import dev.akdubey.regrag.service.HitView;
import dev.akdubey.regrag.store.AuditRecord;
import dev.akdubey.regrag.store.AuditStore;
import dev.akdubey.regrag.store.StatsStore;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * The HTTP API under {@code /v1}, the same contract as the Python build: ingest, documents, search, ask, audit,
 * eval and statistics.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class ApiController {

    private static final Logger log = LoggerFactory.getLogger(ApiController.class);

    /** {@code POST /v1/ingest}: no body (or no markdown) re-reads the corpus folder; markdown adds one version. */
    public record IngestRequest(@Size(max = 200_000) String markdown, @Size(max = 200) String fileName) {
    }

    public record SearchRequest(@NotBlank @Size(max = 2000) String query, @Min(1) @Max(50) Integer k, String mode,
            LocalDate asOf) {
    }

    public record SearchResponse(String query, String mode, int k, LocalDate asOf, String index, String embedder,
            boolean embedderStandIn, List<HitView> hits) {
    }

    public record AskRequest(@NotBlank @Size(max = 2000) String question, LocalDate asOf) {
    }

    public record EvalRequest(String config, @Min(1) @Max(10) Integer k) {
    }

    private final RagEngine engine;
    private final CorpusService corpus;
    private final AskService ask;
    private final EvalService eval;
    private final AuditStore audit;
    private final StatsStore stats;

    public ApiController(RagEngine engine, CorpusService corpus, AskService ask, EvalService eval, AuditStore audit,
            StatsStore stats) {
        this.engine = engine;
        this.corpus = corpus;
        this.ask = ask;
        this.eval = eval;
        this.audit = audit;
        this.stats = stats;
    }

    @PostMapping("/v1/ingest")
    public CorpusService.IngestResult ingest(@Valid @RequestBody(required = false) IngestRequest body) {
        if (body == null || body.markdown() == null || body.markdown().isBlank()) {
            log.info("re-indexing corpus folder");
            return corpus.reindexFolder();
        }
        return corpus.upload(body.markdown(), body.fileName());
    }

    @GetMapping("/v1/documents")
    public List<CorpusService.DocumentView> documents(@RequestParam(name = "as_of", required = false) LocalDate asOf) {
        return corpus.documents(asOf);
    }

    /** The full text of one chunk, for the UI's citation chips. */
    @GetMapping("/v1/chunks/{chunkId}")
    public Map<String, Object> chunk(@PathVariable String chunkId) {
        Chunk c = engine.corpus().chunk(chunkId);
        if (c == null) {
            throw new ApiException(HttpStatus.NOT_FOUND, "not_found", "no chunk " + chunkId);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("chunk_id", c.chunkId());
        out.put("doc_id", c.docId());
        out.put("version", c.version());
        out.put("section", c.section());
        out.put("heading", c.sectionHeading());
        out.put("title", c.title());
        out.put("effective_date", c.effectiveDate());
        out.put("text", c.text());
        return out;
    }

    @PostMapping("/v1/search")
    public SearchResponse search(@Valid @RequestBody SearchRequest body) {
        RetrievalMode mode = RetrievalMode.parse(body.mode());
        int k = body.k() == null ? 10 : body.k();
        LocalDate asOf = body.asOf() == null ? engine.today() : body.asOf();
        List<HitView> hits = engine.search(body.query(), mode, k, asOf).stream().map(HitView::of).toList();
        log.info("search: mode={} k={} hits={}", mode.wire(), k, hits.size());
        return new SearchResponse(body.query(), mode.wire(), k, asOf, engine.index().name(), engine.embedder().name(),
                engine.embedder().standIn(), hits);
    }

    @PostMapping("/v1/ask")
    public AskResponse ask(@Valid @RequestBody AskRequest body, HttpServletRequest request) {
        String requestId = (String) request.getAttribute(RequestIdFilter.ATTRIBUTE);
        return ask.ask(requestId, body.question(), body.asOf(), request.getRemoteAddr());
    }

    @GetMapping("/v1/audit/{requestId}")
    public AuditRecord auditEntry(@PathVariable String requestId) {
        return audit.find(requestId)
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "not_found", "no audit entry " + requestId));
    }

    @GetMapping("/v1/audit")
    public List<AuditRecord> recentAudit(@RequestParam(defaultValue = "50") int limit) {
        return audit.recent(Math.max(1, Math.min(limit, 500)));
    }

    @PostMapping("/v1/eval/run")
    public Map<String, Object> runEval(@Valid @RequestBody(required = false) EvalRequest body) {
        String config = body == null || body.config() == null ? "default" : body.config();
        int k = body == null || body.k() == null ? 5 : body.k();
        return eval.run(config, k);
    }

    @GetMapping("/v1/eval/last")
    public Map<String, Object> lastEval() {
        Map<String, Object> last = eval.last();
        if (last == null) {
            throw new ApiException(HttpStatus.NOT_FOUND, "not_found", "no eval has run yet");
        }
        return last;
    }

    @GetMapping("/v1/stats")
    public Map<String, Object> stats() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("documents", stats.docStats());
        out.put("refusals", stats.refusalStats());
        return out;
    }
}
