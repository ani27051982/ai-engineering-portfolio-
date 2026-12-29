package dev.akdubey.llmobs.ingest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.config.MessageSchema;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.SpanWire;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.OutboxMessage;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The ingest path of {@code POST /v1/traces}: validate each span, merge the batch resource into its attributes,
 * derive app, route and model, price it, store it once per span id and, when Kafka is on, write a
 * {@code <prefix>.spans.v1} outbox message in the same transaction.
 *
 * <p>Why an outbox and not a direct idempotent send: the online evaluators must see exactly the spans the store
 * kept. A direct send after the commit loses the event when the process dies in between, and a send before the
 * commit publishes spans that a failed transaction never stored. The outbox makes "stored" and "published" agree;
 * the relay's producer is idempotent, and consumers deduplicate on (span id, evaluator).
 *
 * @author Animesh Kumar Dubey
 */
public final class Collector {

    private static final Logger log = LoggerFactory.getLogger(Collector.class);

    /** Thrown for a body that is not a span batch at all (HTTP 400) or too large (HTTP 413). */
    public static final class BadBatchException extends RuntimeException {
        private final int status;

        public BadBatchException(int status, String message) {
            super(message);
            this.status = status;
        }

        public int status() {
            return status;
        }
    }

    private final Store store;
    private final SpanValidator validator;
    private final PriceTable prices;
    private final LlmobsMetrics metrics;
    private final ObjectMapper json;
    private final Clock clock;
    private final String spansTopic;
    private final MessageSchema messageSchema = new MessageSchema("schemas/span.ingested.v1.schema.json");
    private volatile SpanListener listener = SpanListener.NONE;

    /**
     * @param spansTopic the topic to write outbox messages for, or null when Kafka is off
     */
    public Collector(Store store, SpanValidator validator, PriceTable prices, LlmobsMetrics metrics, ObjectMapper json,
                     Clock clock, String spansTopic) {
        this.store = store;
        this.validator = validator;
        this.prices = prices;
        this.metrics = metrics;
        this.json = json;
        this.clock = clock;
        this.spansTopic = spansTopic;
    }

    public void setListener(SpanListener listener) {
        this.listener = listener == null ? SpanListener.NONE : listener;
    }

    public IngestResult ingest(JsonNode body, String correlationId) {
        if (body == null || !body.isObject() || !body.path("spans").isArray()) {
            throw new BadBatchException(400, "body must be a JSON object with a spans array");
        }
        int n = body.path("spans").size();
        if (n > SpanValidator.MAX_SPANS) {
            throw new BadBatchException(413, "a batch holds at most " + SpanValidator.MAX_SPANS + " spans, got " + n);
        }
        List<String> envelopeErrors = validator.validateEnvelope(body);
        if (!envelopeErrors.isEmpty()) {
            throw new BadBatchException(400, "invalid batch: " + String.join("; ", envelopeErrors));
        }
        JsonNode resource = body.path("resource");
        Instant receivedAt = clock.instant();
        List<StoredSpan> valid = new ArrayList<>();
        List<IngestResult.Rejected> rejected = new ArrayList<>();
        int index = 0;
        for (JsonNode node : body.path("spans")) {
            List<String> errors = validator.validateSpan(node);
            if (errors.isEmpty()) {
                valid.add(enrich(node, resource, receivedAt));
            } else {
                String spanId = node.path("span_id").isTextual() ? node.path("span_id").asText() : null;
                rejected.add(new IngestResult.Rejected(index, spanId, errors));
                log.info("span rejected correlation_id={} index={} span_id={} errors={}", correlationId, index,
                        spanId, errors);
            }
            index++;
        }
        List<StoredSpan> inserted = valid.isEmpty() ? List.of()
                : store.insertSpans(valid, spansTopic == null ? Store.OutboxFactory.NONE
                        : spans -> spans.stream().map(s -> outboxMessage(s, correlationId)).toList());
        int duplicates = valid.size() - inserted.size();
        inserted.forEach(metrics::ingested);
        inserted.stream().filter(s -> s.isLlm() && s.costUsd() == null).forEach(s -> {
            metrics.unpriced(s.model());
            log.info("no price for model={} span_id={} correlation_id={}", s.model(), s.spanId(), correlationId);
        });
        metrics.rejected(rejected.size());
        metrics.duplicates(duplicates);
        metrics.batchSize(n);
        log.info("batch ingested correlation_id={} spans={} accepted={} duplicates={} rejected={}", correlationId, n,
                inserted.size(), duplicates, rejected.size());
        if (!inserted.isEmpty()) {
            try {
                listener.stored(inserted);
            } catch (RuntimeException e) {
                // The spans are stored; a failing in-process evaluator must not fail the ingest.
                log.warn("span listener failed correlation_id={} error={}", correlationId, e.toString());
            }
        }
        return new IngestResult(inserted.size(), duplicates, rejected);
    }

    /** The stored form of a valid span: resource merged in, app/route/model derived, cost computed. */
    public StoredSpan enrich(JsonNode node, JsonNode resource, Instant receivedAt) {
        SpanData raw = SpanWire.fromJson(node);
        Map<String, Object> attrs = new LinkedHashMap<>(raw.attributes());
        if (resource != null && resource.isObject()) {
            resource.fields().forEachRemaining(e -> attrs.putIfAbsent(e.getKey(), e.getValue().asText()));
        }
        SpanData span = new SpanData(raw.traceId(), raw.spanId(), raw.parentSpanId(), raw.name(), raw.kind(),
                raw.startTimeUnixNano(), raw.endTimeUnixNano(), raw.status(), raw.statusMessage(), attrs, raw.prompt(),
                raw.completion(), raw.retrievedContext());
        String app = span.attribute(Attr.APP) != null ? span.attribute(Attr.APP) : span.attribute("service.name");
        String model = span.attribute(Attr.GEN_AI_REQUEST_MODEL);
        BigDecimal cost = null;
        if ("llm".equals(span.kind())) {
            String priced = prices.knows(span.attribute(Attr.GEN_AI_RESPONSE_MODEL))
                    ? span.attribute(Attr.GEN_AI_RESPONSE_MODEL) : model;
            Object in = attrs.get(Attr.GEN_AI_INPUT_TOKENS);
            Object out = attrs.get(Attr.GEN_AI_OUTPUT_TOKENS);
            cost = prices.cost(priced, in instanceof Number x ? x.longValue() : 0L,
                    out instanceof Number y ? y.longValue() : 0L);
        }
        return new StoredSpan(span, app, span.attribute(Attr.ROUTE), model, cost, receivedAt);
    }

    /** The {@code span.ingested.v1} message of a stored span. */
    public ObjectNode ingestedMessage(StoredSpan s) {
        ObjectNode m = json.createObjectNode();
        m.put("schema_version", 1);
        m.set("span", SpanWire.toJson(json, s.span()));
        m.put("app", s.app());
        m.put("route", s.route());
        m.put("model", s.model());
        if (s.costUsd() == null) {
            m.putNull("cost_usd");
        } else {
            m.put("cost_usd", Num.money(s.costUsd()));
        }
        m.put("duration_ms", s.durationMs());
        m.put("received_at", Num.iso(s.receivedAt()));
        return m;
    }

    private OutboxMessage outboxMessage(StoredSpan s, String correlationId) {
        try {
            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("schema-version", "1");
            headers.put("correlation-id", correlationId == null ? "" : correlationId);
            ObjectNode message = ingestedMessage(s);
            messageSchema.check(message);
            return new OutboxMessage(0, spansTopic, s.traceId(), json.writeValueAsString(message), headers,
                    clock.instant());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    public Store store() {
        return store;
    }
}
