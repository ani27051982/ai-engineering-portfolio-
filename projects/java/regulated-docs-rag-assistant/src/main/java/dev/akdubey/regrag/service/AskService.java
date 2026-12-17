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
 * event and the metrics. A question with personal data skips the cache and is audited in redacted form only.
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
    private final AnswerCache cache;
    private final RateLimiter rateLimiter;
    private final AuditStore audit;
    private final AnswerEvents events;
    private final EventSink sink;
    private final ObjectMapper json;
    private final MeterRegistry meters;
    private final Clock clock;
    private final Timer latency;

    public AskService(RagEngine engine, AnswerCache cache, RateLimiter rateLimiter, AuditStore audit,
            AnswerEvents events, EventSink sink, ObjectMapper json, MeterRegistry meters, Clock clock) {
        this.engine = engine;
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

    public AskResponse ask(String requestId, String question, LocalDate asOf, String client) {
        if (!rateLimiter.allow(client)) {
            meters.counter("regrag.ask.rate_limited").increment();
            throw new RateLimitedException();
        }
        long start = System.nanoTime();
        LocalDate date = asOf == null ? engine.today() : asOf;
        String mode = engine.settings().askMode().wire();
        PiiDetector.Finding pii = engine.piiDetector().detect(question);
        String key = pii.found() ? null : cacheKey(question, date, mode);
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
            AskOutcome outcome = engine.ask(question, date);
            response = AskResponse.of(requestId, outcome, mode, engine.generator().standIn(), ms(start));
            auditQuestion = outcome.questionForAudit();
            if (key != null) {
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
                retrieved, r.answer(), json.valueToTree(r.citations()), r.refused(), r.refusalReason(), r.detail(),
                r.generator(), r.corpusVersion(), r.latencyMs(), r.cached());
        audit.record(record, event);
        if (event != null) {
            sink.afterAudit(r.requestId(), event);
        }
    }

    private String cacheKey(String question, LocalDate date, String mode) {
        return RagEngine.sha256(engine.corpus().version() + "|" + date + "|" + mode + "|" + engine.generator().name()
                + "|" + Tokenizer.normaliseQuestion(question));
    }

    private static double ms(long start) {
        return Math.round((System.nanoTime() - start) / 1000.0) / 1000.0;
    }
}
