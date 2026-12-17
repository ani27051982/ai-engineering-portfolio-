package dev.akdubey.llmobs.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.SpanWire;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres store (schema in {@code db/migration}, applied by Flyway). Idempotent span ingest uses
 * {@code INSERT ... ON CONFLICT (span_id) DO NOTHING RETURNING span_id}, so only spans that were really inserted
 * get an outbox row, in the same transaction. The outbox relay claims rows with {@code FOR UPDATE SKIP LOCKED},
 * so two collector replicas never publish the same row at the same time.
 *
 * @author Animesh Kumar Dubey
 */
public final class JdbcStore implements Store {

    private static final Logger log = LoggerFactory.getLogger(JdbcStore.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final ObjectMapper json;

    public JdbcStore(JdbcTemplate jdbc, TransactionTemplate tx, ObjectMapper json) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.json = json;
    }

    private final RowMapper<StoredSpan> spanRow = (rs, i) -> new StoredSpan(
            SpanWire.fromJson(readTree(rs.getString("span"))), rs.getString("app"), rs.getString("route"),
            rs.getString("model"), rs.getBigDecimal("cost_usd"), rs.getTimestamp("received_at").toInstant());

    @Override
    public List<StoredSpan> insertSpans(List<StoredSpan> spans, OutboxFactory outbox) {
        return tx.execute(status -> {
            List<StoredSpan> inserted = new ArrayList<>();
            for (StoredSpan s : spans) {
                SpanData d = s.span();
                List<String> ids = jdbc.queryForList("""
                        INSERT INTO spans (span_id, trace_id, parent_span_id, name, kind, start_ns, end_ns, status, app,
                                           route, model, input_tokens, output_tokens, cost_usd, received_at, span)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb)
                        ON CONFLICT (span_id) DO NOTHING RETURNING span_id""", String.class,
                        d.spanId(), d.traceId(), d.parentSpanId(), d.name(), d.kind(), d.startTimeUnixNano(),
                        d.endTimeUnixNano(), d.status(), s.app(), s.route(), s.model(), s.inputTokens(),
                        s.outputTokens(), s.costUsd(), Timestamp.from(s.receivedAt()), write(SpanWire.toJson(json, d)));
                if (!ids.isEmpty()) {
                    inserted.add(s);
                }
            }
            for (OutboxMessage m : outbox.messages(inserted)) {
                insertOutbox(m);
            }
            return inserted;
        });
    }

    private void insertOutbox(OutboxMessage m) {
        jdbc.update("INSERT INTO outbox (topic, record_key, payload, headers, created_at) VALUES (?, ?, ?, ?::jsonb, ?)",
                m.topic(), m.key(), m.payload(), write(m.headers()), Timestamp.from(m.createdAt()));
    }

    @Override
    public Optional<StoredSpan> span(String spanId) {
        return jdbc.query("SELECT * FROM spans WHERE span_id = ?", spanRow, spanId).stream().findFirst();
    }

    @Override
    public List<StoredSpan> trace(String traceId) {
        return jdbc.query("SELECT * FROM spans WHERE trace_id = ? ORDER BY start_ns, span_id", spanRow, traceId);
    }

    @Override
    public List<TraceSummary> traces(TraceFilter f, int limit) {
        // Pick the trace ids in SQL (filters and ordering on the trace level), then build the summaries from the
        // spans in Java with the same code as the in-memory store.
        StringBuilder sql = new StringBuilder("""
                SELECT trace_id,
                       COALESCE(MIN(start_ns) FILTER (WHERE parent_span_id IS NULL), MIN(start_ns)) AS trace_start
                FROM spans GROUP BY trace_id HAVING TRUE""");
        List<Object> args = new ArrayList<>();
        if (f.route() != null) {
            sql.append(" AND bool_or(route = ?)");
            args.add(f.route());
        }
        if (f.app() != null) {
            sql.append(" AND bool_or(app = ?)");
            args.add(f.app());
        }
        if (f.model() != null) {
            sql.append(" AND bool_or(model = ?)");
            args.add(f.model());
        }
        if (f.status() != null) {
            sql.append("ERROR".equalsIgnoreCase(f.status()) ? " AND bool_or(status = 'ERROR')"
                    : " AND NOT bool_or(status = 'ERROR')");
        }
        if (f.minLatencyMs() != null) {
            // The root's duration, or latest end minus earliest start when there is no root.
            sql.append("""
                     AND COALESCE(MIN(end_ns - start_ns) FILTER (WHERE parent_span_id IS NULL),
                                  MAX(end_ns) - MIN(start_ns)) >= ?""");
            args.add(Math.round(Math.ceil(f.minLatencyMs() * 1_000_000 - 500)));
        }
        sql.append(" ORDER BY trace_start DESC, trace_id LIMIT ?");
        args.add(limit);
        List<String> ids = jdbc.query(sql.toString(), (rs, i) -> rs.getString("trace_id"), args.toArray());
        if (ids.isEmpty()) {
            return List.of();
        }
        Map<String, List<StoredSpan>> grouped = new LinkedHashMap<>();
        ids.forEach(id -> grouped.put(id, new ArrayList<>()));
        jdbc.query("SELECT * FROM spans WHERE trace_id = ANY (?) ORDER BY start_ns, span_id", spanRow,
                (Object) ids.toArray(String[]::new)).forEach(s -> grouped.get(s.traceId()).add(s));
        List<TraceSummary> out = new ArrayList<>();
        grouped.forEach((id, spans) -> {
            TraceSummary s = TraceSummary.of(spans);
            if (s.matches(f, spans)) {
                out.add(s);
            }
        });
        return out;
    }

    @Override
    public List<StoredSpan> spansEndingIn(long fromExclusive, long toInclusive) {
        return jdbc.query("SELECT * FROM spans WHERE end_ns > ? AND end_ns <= ? ORDER BY end_ns, span_id", spanRow,
                fromExclusive, toInclusive);
    }

    @Override
    public Optional<Long> latestSpanEndNanos() {
        return Optional.ofNullable(jdbc.queryForObject("SELECT MAX(end_ns) FROM spans", Long.class));
    }

    @Override
    public long spanCount() {
        Long n = jdbc.queryForObject("SELECT COUNT(*) FROM spans", Long.class);
        return n == null ? 0 : n;
    }

    private final RowMapper<EvalResult> evalRow = (rs, i) -> new EvalResult(rs.getString("span_id"),
            rs.getString("trace_id"), rs.getString("evaluator"), rs.getBoolean("passed"), nullableDouble(rs, "score"),
            rs.getString("reason"), rs.getString("app"), rs.getString("route"), rs.getString("model"),
            rs.getLong("span_end_ns"), rs.getTimestamp("evaluated_at").toInstant());

    @Override
    public void saveEvalResults(List<EvalResult> results) {
        if (results.isEmpty()) {
            return;
        }
        tx.executeWithoutResult(status -> {
            for (EvalResult r : results) {
                jdbc.update("""
                        INSERT INTO eval_results (span_id, evaluator, trace_id, passed, score, reason, app, route, model,
                                                  span_end_ns, evaluated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (span_id, evaluator) DO UPDATE SET passed = EXCLUDED.passed, score = EXCLUDED.score,
                            reason = EXCLUDED.reason, evaluated_at = EXCLUDED.evaluated_at""",
                        r.spanId(), r.evaluator(), r.traceId(), r.passed(), r.score(), r.reason(), r.app(), r.route(),
                        r.model(), r.spanEndNanos(), Timestamp.from(r.evaluatedAt()));
            }
        });
    }

    @Override
    public List<EvalResult> evalResultsForTrace(String traceId) {
        return jdbc.query("SELECT * FROM eval_results WHERE trace_id = ? ORDER BY span_id, evaluator", evalRow, traceId);
    }

    @Override
    public List<EvalResult> evalResultsEndingIn(long fromExclusive, long toInclusive) {
        return jdbc.query("SELECT * FROM eval_results WHERE span_end_ns > ? AND span_end_ns <= ?", evalRow,
                fromExclusive, toInclusive);
    }

    private final RowMapper<AlertRecord> alertRow = (rs, i) -> new AlertRecord(rs.getString("alert_id"),
            rs.getString("rule"), rs.getString("type"), rs.getString("fingerprint"), rs.getString("severity"),
            rs.getString("state"), nullableDouble(rs, "value"), rs.getDouble("threshold"),
            readMap(rs.getString("labels")), instant(rs, "started_at"), instant(rs, "fired_at"),
            instant(rs, "resolved_at"), instant(rs, "last_evaluated_at"), rs.getString("summary"));

    @Override
    public Optional<AlertRecord> openAlert(String rule) {
        return jdbc.query("SELECT * FROM alerts WHERE rule = ? AND state IN ('pending', 'firing')", alertRow, rule)
                .stream().findFirst();
    }

    @Override
    public void saveAlert(AlertRecord a) {
        jdbc.update("""
                INSERT INTO alerts (alert_id, rule, type, fingerprint, severity, state, value, threshold, labels, started_at,
                                    fired_at, resolved_at, last_evaluated_at, summary)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?, ?)
                ON CONFLICT (alert_id) DO UPDATE SET state = EXCLUDED.state, value = EXCLUDED.value,
                    fired_at = EXCLUDED.fired_at, resolved_at = EXCLUDED.resolved_at,
                    last_evaluated_at = EXCLUDED.last_evaluated_at""",
                a.alertId(), a.rule(), a.type(), a.fingerprint(), a.severity(), a.state(), a.value(), a.threshold(),
                write(a.labels()), ts(a.startedAt()), ts(a.firedAt()), ts(a.resolvedAt()), ts(a.lastEvaluatedAt()),
                a.summary());
    }

    @Override
    public void deleteAlert(String alertId) {
        jdbc.update("DELETE FROM alerts WHERE alert_id = ? AND state = 'pending'", alertId);
    }

    @Override
    public boolean recordAlertTransition(AlertRecord alert, Instant at, OutboxMessage message) {
        Boolean recorded = tx.execute(status -> {
            int n = jdbc.update("INSERT INTO alert_events (alert_id, state, event_at) VALUES (?, ?, ?) "
                    + "ON CONFLICT DO NOTHING", alert.alertId(), alert.state(), Timestamp.from(at));
            if (n == 0) {
                return false;
            }
            saveAlert(alert);
            if (message != null) {
                insertOutbox(message);
            }
            return true;
        });
        return Boolean.TRUE.equals(recorded);
    }

    @Override
    public List<AlertRecord> alerts(String state, String rule, int limit) {
        StringBuilder sql = new StringBuilder("SELECT * FROM alerts WHERE TRUE");
        List<Object> args = new ArrayList<>();
        if (state != null) {
            sql.append(" AND state = ?");
            args.add(state);
        }
        if (rule != null) {
            sql.append(" AND rule = ?");
            args.add(rule);
        }
        sql.append(" ORDER BY started_at DESC, rule LIMIT ?");
        args.add(limit);
        return jdbc.query(sql.toString(), alertRow, args.toArray());
    }

    @Override
    public void saveOfflineRun(String runId, JsonNode report) {
        jdbc.update("""
                INSERT INTO offline_runs (run_id, variant, dataset, report) VALUES (?, ?, ?, ?::jsonb)
                ON CONFLICT (run_id) DO UPDATE SET variant = EXCLUDED.variant, dataset = EXCLUDED.dataset,
                    report = EXCLUDED.report, stored_at = now()""",
                runId, report.path("variant").asText(null), report.path("dataset").asText(null), write(report));
    }

    @Override
    public Optional<JsonNode> offlineRun(String runId) {
        return jdbc.query("SELECT report FROM offline_runs WHERE run_id = ?", (rs, i) -> readTree(rs.getString(1)), runId)
                .stream().findFirst();
    }

    @Override
    public List<JsonNode> offlineRuns() {
        return jdbc.query("SELECT report FROM offline_runs ORDER BY stored_at DESC, run_id",
                (rs, i) -> readTree(rs.getString(1)));
    }

    @Override
    public int relayOutbox(int limit, OutboxPublisher publisher) {
        Integer n = tx.execute(status -> {
            List<OutboxMessage> batch = jdbc.query("""
                    SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED""",
                    (rs, i) -> new OutboxMessage(rs.getLong("id"), rs.getString("topic"), rs.getString("record_key"),
                            rs.getString("payload"), readMap(rs.getString("headers")),
                            rs.getTimestamp("created_at").toInstant()), limit);
            if (batch.isEmpty()) {
                return 0;
            }
            List<OutboxMessage> done = publisher.publish(batch);
            for (OutboxMessage m : done) {
                jdbc.update("UPDATE outbox SET published_at = now() WHERE id = ?", m.id());
            }
            return done.size();
        });
        return n == null ? 0 : n;
    }

    @Override
    public long outboxPending() {
        Long n = jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL", Long.class);
        return n == null ? 0 : n;
    }

    @Override
    public boolean ping() {
        try {
            jdbc.queryForObject("SELECT 1", Integer.class);
            return true;
        } catch (RuntimeException e) {
            log.warn("postgres ping failed error={}", e.toString());
            return false;
        }
    }

    private JsonNode readTree(String text) {
        try {
            return json.readTree(text);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("stored JSON is unreadable", e);
        }
    }

    private Map<String, String> readMap(String text) {
        try {
            return text == null ? Map.of() : json.readValue(text, new TypeReference<LinkedHashMap<String, String>>() { });
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("stored JSON is unreadable", e);
        }
    }

    private String write(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(e);
        }
    }

    private static Double nullableDouble(ResultSet rs, String column) throws SQLException {
        double v = rs.getDouble(column);
        return rs.wasNull() ? null : v;
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp t = rs.getTimestamp(column);
        return t == null ? null : t.toInstant();
    }

    private static Timestamp ts(Instant i) {
        return i == null ? null : Timestamp.from(i);
    }
}
