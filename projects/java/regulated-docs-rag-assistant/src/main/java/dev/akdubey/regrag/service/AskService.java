package dev.akdubey.regrag.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.regrag.cache.AnswerCache;
import dev.akdubey.regrag.cache.RateLimiter;
import dev.akdubey.regrag.events.AnswerEvents;
import dev.akdubey.regrag.events.EventSink;
import dev.akdubey.regrag.pipeline.AskOutcome;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.policy.PiiDetector;
import dev.akdubey.regrag.policy.RefusalReason;
import dev.akdubey.regrag.retrieval.HttpEmbedder;
import dev.akdubey.regrag.store.AuditRecord;
import dev.akdubey.regrag.store.AuditStore;
import dev.akdubey.regrag.text.Tokenizer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * The ask path around the engine: rate limit, answer cache, the engine itself, then the audit row, the answer
 * event and the metrics. A question with personal data skips the cache and is audited in redacted form only. Every
 * question that gets past the rate limit leaves an audit record under an id made here, failed ones included.
 *
 * @author Animesh Kumar Dubey
 */
@Service
public class AskService {

    private static final Logger log = LoggerFactory.getLogger(AskService.class);

    /** The client went over its per-minute limit. */
    public static class RateLimitedException extends RuntimeException {
        public RateLimitedException() {
            super("rate limit exceeded, retry in the next minute");
        }
    }

    private final RagEngine engine;
    private final CorpusService corpus;
    private final AnswerCache cache;
    private final RateLimiter rateLimiter;
    private final AuditStore audit;
    private final AnswerEvents events;
    private final EventSink sink;
    private final ObjectMapper json;
    private final MeterRegistry meters;
    private final Clock clock;
    private final Timer latency;

    public AskService(RagEngine engine, CorpusService corpus, AnswerCache cache, RateLimiter rateLimiter,
            AuditStore audit, AnswerEvents events, EventSink sink, ObjectMapper json, MeterRegistry meters, Clock clock) {
        this.engine = engine;
        this.corpus = corpus;
        this.cache = cache;
        this.rateLimiter = rateLimiter;
        this.audit = audit;
        this.events = events;
        this.sink = sink;
        this.json = json;
        this.meters = meters;
        this.clock = clock;
        this.latency = Timer.builder("regrag.ask.latency").description("Whole ask path, cache hits included")
                .publishPercentiles(0.5, 0.95).register(meters);
    }

    /** @param requestId made by the server: it is the key of the audit record and the id of the event */
    public AskResponse ask(String requestId, String question, LocalDate asOf, String client) {
        if (!rateLimiter.allow(client)) {
            meters.counter("regrag.ask.rate_limited").increment();
            throw new RateLimitedException();
        }
        long start = System.nanoTime();
        corpus.sync();
        LocalDate date = asOf == null ? engine.today() : asOf;
        String mode = engine.settings().askMode().wire();
        PiiDetector.Finding pii = engine.piiDetector().detect(question);
        String corpusVersion = engine.corpus().version();
        String key = pii.found() ? null : cacheKey(corpusVersion, question, date);
        AskResponse response = null;
        String auditQuestion = pii.found() ? pii.redacted() : question.strip();
        if (key != null) {
            Optional<String> hit = cache.get(key);
            if (hit.isPresent()) {
                try {
                    response = json.readValue(hit.get(), AskResponse.class).servedFromCache(requestId, ms(start));
                    meters.counter("regrag.answer.cache", "result", "hit").increment();
                } catch (Exception e) {
                    log.warn("unreadable cache entry ignored: {}", e.getClass().getSimpleName());
                }
            } else {
                meters.counter("regrag.answer.cache", "result", "miss").increment();
            }
        }
        if (response == null) {
            AskOutcome outcome;
            try {
                outcome = engine.ask(question, date);
            } catch (RuntimeException e) {
                recordFailure(requestId, auditQuestion, pii.found(), date, mode, corpusVersion, ms(start), e);
                throw e;
            }
            response = AskResponse.of(requestId, outcome, mode, engine.settings().citationCheck(),
                    engine.generator().standIn(), ms(start));
            auditQuestion = outcome.questionForAudit();
            // A temporary failure must not be repeated from the cache, nor an answer from a newer corpus be kept
            // under the version the key was made with.
            if (key != null && !outcome.temporary() && outcome.corpusVersion().equals(corpusVersion)) {
                try {
                    cache.put(key, json.writeValueAsString(response));
                } catch (Exception e) {
                    log.warn("answer not cached: {}", e.getClass().getSimpleName());
                }
            }
        }
        latency.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        meters.counter("regrag.answers", "outcome", response.refused() ? "refused" : "answered", "reason",
                response.refusalReason() == null ? "none" : response.refusalReason()).increment();
        record(response, auditQuestion, pii.found());
        log.info("ask finished: refused={} reason={} citations={} retrieved={} cached={} latency_ms={}",
                response.refused(), response.refusalReason(), response.citations().size(),
                response.retrieval().size(), response.cached(), Math.round(response.latencyMs() * 1000) / 1000.0);
        return response;
    }

    /** Best effort: the store may be what failed. */
    private void recordFailure(String requestId, String question, boolean redacted, LocalDate asOf, String mode,
            String corpusVersion, double latencyMs, RuntimeException failure) {
        String detail = failure instanceof HttpEmbedder.EmbeddingException ? "embedding service failed"
                : "internal error: " + failure.getClass().getSimpleName();
        meters.counter("regrag.answers", "outcome", "failed", "reason", "none").increment();
        AskResponse r = new AskResponse(requestId, AskOutcome.NOT_PROCESSED, List.of(), true,
                RefusalReason.UNSUPPORTED_ANSWER.name(), detail, List.of(), List.of(), 0,
                engine.settings().citationCheck(), null, asOf, mode, engine.generator().name(),
                engine.generator().standIn(), corpusVersion, false, latencyMs);
        try {
            record(r, question, redacted);
        } catch (RuntimeException e) {
            log.error("failed question not audited: error={}", e.getClass().getSimpleName());
        }
    }

    private void record(AskResponse r, String question, boolean redacted) {
        ObjectNode event = events.build(r, clock.instant());
        List<String> problems = events.validate(event);
        if (!problems.isEmpty()) {
            // A bug, not bad input: keep the audit row, drop the event, make it visible.
            log.error("answer event violates its schema, not published: {}", problems);
            event = null;
        }
        ArrayNode retrieved = json.createArrayNode();
        r.retrieval().forEach(h -> retrieved.addObject().put("chunk_id", h.chunkId()).put("doc_id", h.docId())
                .put("version", h.version()).put("section", h.section()).put("rank", h.rank())
                .put("score", h.score()));
        AuditRecord record = new AuditRecord(r.requestId(), clock.instant(), question, redacted, r.asOf(), r.mode(),
                retrieved, r.answer(), json.valueToTree(r.citations()), r.refused(), r.refusalReason(), auditDetail(r),
                r.generator(), r.corpusVersion(), r.latencyMs(), r.cached());
        audit.record(record, event);
        if (event != null) {
            sink.afterAudit(r.requestId(), event);
        }
    }

    /** The audit has no column of its own for the ranking note. */
    private static String auditDetail(AskResponse r) {
        if (r.rankingNote() == null) {
            return r.detail();
        }
        return r.detail() == null ? r.rankingNote() : r.detail() + "; " + r.rankingNote();
    }

    private String cacheKey(String corpusVersion, String question, LocalDate date) {
        return RagEngine.sha256(corpusVersion + "|" + date + "|" + engine.configHash() + "|"
                + Tokenizer.normaliseQuestion(question));
    }

    private static double ms(long start) {
        return Math.round((System.nanoTime() - start) / 1000.0) / 1000.0;
    }
}
