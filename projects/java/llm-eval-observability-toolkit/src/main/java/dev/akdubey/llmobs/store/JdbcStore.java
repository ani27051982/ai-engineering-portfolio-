package dev.akdubey.llmobs.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.SpanWire;
import java.math.BigDecimal;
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
 * get an outbox row, in the same transaction. The outbox relay holds an advisory lock for one round, so one replica
 * at a time publishes and the rows leave in id order.
 *
 * @author Animesh Kumar Dubey
 */
public final class JdbcStore implements Store {

    private static final Logger log = LoggerFactory.getLogger(JdbcStore.class);

    private static final int PURGE_BATCH = 1000;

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

    /** The columns a window or a trace list needs; the span's JSON (prompt, completion, documents) stays in the table. */
    private static final String LIGHT_COLUMNS = "span_id, trace_id, parent_span_id, name, kind, start_ns, end_ns, "
            + "status, app, route, model, input_tokens, output_tokens, cost_usd, received_at";

    private final RowMapper<StoredSpan> lightRow = (rs, i) -> new StoredSpan(new SpanData(rs.getString("trace_id"),
            rs.getString("span_id"), rs.getString("parent_span_id"), rs.getString("name"), rs.getString("kind"),
            rs.getLong("start_ns"), rs.getLong("end_ns"), rs.getString("status"), null,
            Map.of(Attr.GEN_AI_INPUT_TOKENS, rs.getLong("input_tokens"),
                    Attr.GEN_AI_OUTPUT_TOKENS, rs.getLong("output_tokens")), null, null, null),
            rs.getString("app"), rs.getString("route"), rs.getString("model"), rs.getBigDecimal("cost_usd"),
            rs.getTimestamp("received_at").toInstant());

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
                SELECT trace_id, MIN(start_ns) AS trace_start FROM spans GROUP BY trace_id HAVING TRUE""");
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
            // The earliest root's duration, or latest end minus earliest start when there is no root.
            // The space is apart because a text block loses the blanks its lines have in common.
            sql.append(' ').append("""
                     AND COALESCE((array_agg(end_ns - start_ns ORDER BY start_ns, span_id)
                                      FILTER (WHERE parent_span_id IS NULL))[1],
                                  MAX(end_ns) - MIN(start_ns)) >= ?""");
            args.add(Math.round(Math.ceil(f.minLatencyMs() * 1_000_000 - 500)));
        }
        sql.append(" ORDER BY trace_start DESC, trace_id DESC LIMIT ?");
        args.add(limit);
        List<String> ids = jdbc.query(sql.toString(), (rs, i) -> rs.getString("trace_id"), args.toArray());
        if (ids.isEmpty()) {
            return List.of();
        }
        Map<String, List<StoredSpan>> grouped = new LinkedHashMap<>();
        ids.forEach(id -> grouped.put(id, new ArrayList<>()));
        jdbc.query("SELECT " + LIGHT_COLUMNS + " FROM spans WHERE trace_id = ANY (?) ORDER BY start_ns, span_id", lightRow,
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

    /** Appends the selector's conditions, the same ones as {@link SpanSelector#matches}. */
    private static String where(String endColumn, long fromExclusive, long toInclusive, SpanSelector sel,
                                List<Object> args) {
        StringBuilder sql = new StringBuilder(" WHERE ").append(endColumn).append(" > ? AND ").append(endColumn)
                .append(" <= ?");
        args.add(fromExclusive);
        args.add(toInclusive);
        if (sel.app() == null) {
            sql.append(" AND app IS DISTINCT FROM ?");
            args.add(SpanSelector.OFFLINE_APP);
        } else {
            sql.append(" AND app = ?");
            args.add(sel.app());
        }
        if (sel.route() != null) {
            sql.append(" AND route = ?");
            args.add(sel.route());
        }
        if (sel.model() != null) {
            sql.append(" AND model = ?");
            args.add(sel.model());
        }
        return sql.toString();
    }

    @Override
    public List<StoredSpan> llmSpansEndingIn(long fromExclusive, long toInclusive, SpanSelector sel) {
        List<Object> args = new ArrayList<>();
        String where = where("end_ns", fromExclusive, toInclusive, sel, args);
        return jdbc.query("SELECT " + LIGHT_COLUMNS + " FROM spans" + where + " AND kind = 'llm'", lightRow,
                args.toArray());
    }

    @Override
    public BigDecimal costEndingIn(long fromExclusive, long toInclusive, SpanSelector sel) {
        List<Object> args = new ArrayList<>();
        String where = where("end_ns", fromExclusive, toInclusive, sel, args);
        return jdbc.queryForObject("SELECT COALESCE(SUM(cost_usd), 0) FROM spans" + where, BigDecimal.class,
                args.toArray());
    }

    @Override
    public Optional<Long> latestSpanEndNanos(long notAfter) {
        return Optional.ofNullable(jdbc.queryForObject(
                "SELECT MAX(end_ns) FROM spans WHERE end_ns <= ? AND app IS DISTINCT FROM ?", Long.class, notAfter,
                SpanSelector.OFFLINE_APP));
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
    public List<EvalResult> saveEvalResults(List<EvalResult> results) {
        if (results.isEmpty()) {
            return List.of();
        }
        return tx.execute(status -> {
            List<EvalResult> stored = new ArrayList<>();
            for (EvalResult r : results) {
                int n = jdbc.update("""
                        INSERT INTO eval_results (span_id, evaluator, trace_id, passed, score, reason, app, route, model,
                                                  span_end_ns, evaluated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (span_id, evaluator) DO NOTHING""",
                        r.spanId(), r.evaluator(), r.traceId(), r.passed(), r.score(), r.reason(), r.app(), r.route(),
                        r.model(), r.spanEndNanos(), Timestamp.from(r.evaluatedAt()));
                if (n > 0) {
                    stored.add(r);
                }
            }
            return stored;
        });
    }

    @Override
    public List<EvalResult> evalResultsForTrace(String traceId) {
        return jdbc.query("SELECT * FROM eval_results WHERE trace_id = ? ORDER BY span_id, evaluator", evalRow, traceId);
    }

    @Override
    public List<EvalCount> evalCountsEndingIn(long fromExclusive, long toInclusive, SpanSelector sel) {
        List<Object> args = new ArrayList<>();
        String where = where("span_end_ns", fromExclusive, toInclusive, sel, args);
        return jdbc.query("SELECT evaluator, app, route, model, COUNT(*) AS total, "
                + "COUNT(*) FILTER (WHERE passed) AS passed FROM eval_results" + where
                + " GROUP BY evaluator, app, route, model", (rs, i) -> new EvalCount(rs.getString("evaluator"),
                rs.getString("app"), rs.getString("route"), rs.getString("model"), rs.getLong("total"),
                rs.getLong("passed")), args.toArray());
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
    public void updateAlertValue(AlertRecord a) {
        jdbc.update("UPDATE alerts SET value = ?, last_evaluated_at = ? WHERE alert_id = ? AND state = ?", a.value(),
                ts(a.lastEvaluatedAt()), a.alertId(), a.state());
    }

    @Override
    public boolean deletePendingAlert(String alertId) {
        return jdbc.update("DELETE FROM alerts WHERE alert_id = ? AND state = 'pending'", alertId) > 0;
    }

    @Override
    public boolean transitionAlert(String fromState, AlertRecord a, Instant at, OutboxMessage message) {
        Boolean changed = tx.execute(status -> {
            // ON CONFLICT without a target covers both the alert id and the one-open-alert-per-rule index.
            int n = fromState == null ? jdbc.update("""
                    INSERT INTO alerts (alert_id, rule, type, fingerprint, severity, state, value, threshold, labels,
                                        started_at, fired_at, resolved_at, last_evaluated_at, summary)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING""",
                    a.alertId(), a.rule(), a.type(), a.fingerprint(), a.severity(), a.state(), a.value(),
                    a.threshold(), write(a.labels()), ts(a.startedAt()), ts(a.firedAt()), ts(a.resolvedAt()),
                    ts(a.lastEvaluatedAt()), a.summary())
                    : jdbc.update("""
                    UPDATE alerts SET state = ?, value = ?, fired_at = ?, resolved_at = ?, last_evaluated_at = ?
                    WHERE alert_id = ? AND state = ?""", a.state(), a.value(), ts(a.firedAt()), ts(a.resolvedAt()),
                    ts(a.lastEvaluatedAt()), a.alertId(), fromState);
            if (n == 0) {
                return false;
            }
            if (!"pending".equals(a.state())
                    && jdbc.update("INSERT INTO alert_events (alert_id, state, event_at) VALUES (?, ?, ?) "
                            + "ON CONFLICT DO NOTHING", a.alertId(), a.state(), Timestamp.from(at)) > 0
                    && message != null) {
                insertOutbox(message);
            }
            return true;
        });
        return Boolean.TRUE.equals(changed);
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
            // One relay at a time (per schema), so rows are published in the order they were written. The lock ends
            // with the transaction; if this process freezes while holding it, Postgres ends the session.
            if (!Boolean.TRUE.equals(jdbc.queryForObject("SELECT pg_try_advisory_xact_lock("
                    + "hashtextextended('llmobs-outbox-relay|' || current_schema(), 0))", Boolean.class))) {
                return 0;
            }
            jdbc.execute("SET LOCAL idle_in_transaction_session_timeout = '120s'");
            // SKIP LOCKED: during a rollout a replica of the previous version may relay without the lock.
            List<OutboxMessage> batch = jdbc.query("""
                    SELECT * FROM outbox WHERE published_at IS NULL AND failed_at IS NULL ORDER BY id LIMIT ?
                    FOR UPDATE SKIP LOCKED""",
                    (rs, i) -> new OutboxMessage(rs.getLong("id"), rs.getString("topic"), rs.getString("record_key"),
                            rs.getString("payload"), readMap(rs.getString("headers")),
                            rs.getTimestamp("created_at").toInstant()), limit);
            if (batch.isEmpty()) {
                return 0;
            }
            Relayed result = publisher.publish(batch);
            jdbc.update("UPDATE outbox SET published_at = now() WHERE id = ANY (?)",
                    (Object) result.published().stream().map(OutboxMessage::id).toArray(Long[]::new));
            result.failed().forEach((m, reason) -> jdbc.update(
                    "UPDATE outbox SET failed_at = now(), error = ? WHERE id = ?", reason, m.id()));
            return result.published().size() + result.failed().size();
        });
        return n == null ? 0 : n;
    }

    @Override
    public int purgeOutbox(Instant before) {
        int total = 0;
        int n;
        do {
            n = jdbc.update("""
                    DELETE FROM outbox WHERE id IN (
                        SELECT id FROM outbox WHERE created_at < ? AND (published_at IS NOT NULL OR failed_at IS NOT NULL)
                        ORDER BY id LIMIT ?)""", Timestamp.from(before), PURGE_BATCH);
            total += n;
        } while (n == PURGE_BATCH);
        return total;
    }

    @Override
    public long outboxPending() {
        Long n = jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL AND failed_at IS NULL",
                Long.class);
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
