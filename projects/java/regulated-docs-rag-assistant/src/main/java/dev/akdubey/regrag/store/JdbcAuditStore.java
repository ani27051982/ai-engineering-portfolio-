package dev.akdubey.regrag.store;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres audit trail. With Kafka on, the answer event goes into the {@code outbox} table in the same transaction
 * as the audit row (transactional outbox): the event is published if and only if the audit row exists, and a
 * crash between the two cannot lose or invent an event. With Kafka off, the statistics are updated in that same
 * transaction instead.
 *
 * @author Animesh Kumar Dubey
 */
public final class JdbcAuditStore implements AuditStore {

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    private final String outboxTopic;
    private final JdbcStatsStore directStats;

    /**
     * @param outboxTopic the topic to write outbox rows for, or null when Kafka is off
     * @param directStats the statistics to update in the audit transaction when Kafka is off, else null
     */
    public JdbcAuditStore(JdbcTemplate jdbc, TransactionTemplate tx, ObjectMapper json, String outboxTopic,
            JdbcStatsStore directStats) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.json = json;
        this.outboxTopic = outboxTopic;
        this.directStats = directStats;
    }

    @Override
    public void record(AuditRecord r, ObjectNode event) {
        tx.executeWithoutResult(status -> {
            jdbc.update("""
                    INSERT INTO audit_log (request_id, created_at, question, question_redacted, as_of, mode, retrieved,
                        answer, citations, refused, refusal_reason, detail, generator, corpus_version, latency_ms, cached)
                    VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?::jsonb, ?, ?, ?, ?, ?, ?, ?)
                    """, r.requestId(), Timestamp.from(r.createdAt()), r.question(), r.questionRedacted(),
                    Date.valueOf(r.asOf()), r.mode(), r.retrieved().toString(), r.answer(), r.citations().toString(),
                    r.refused(), r.refusalReason(), r.detail(), r.generator(), r.corpusVersion(), r.latencyMs(),
                    r.cached());
            if (event != null && outboxTopic != null) {
                jdbc.update("INSERT INTO outbox (topic, event_key, payload) VALUES (?, ?, ?::jsonb)", outboxTopic,
                        r.requestId(), event.toString());
            } else if (event != null && directStats != null) {
                directStats.applyInCurrentTransaction(event.path("event_id").asText(), event);
            }
        });
    }

    @Override
    public Optional<AuditRecord> find(String requestId) {
        return jdbc.query("SELECT * FROM audit_log WHERE request_id = ?", this::map, requestId).stream().findFirst();
    }

    @Override
    public List<AuditRecord> recent(int limit) {
        return jdbc.query("SELECT * FROM audit_log ORDER BY created_at DESC, request_id LIMIT ?", this::map, limit);
    }

    private AuditRecord map(ResultSet rs, int i) throws SQLException {
        try {
            return new AuditRecord(rs.getString("request_id"), rs.getTimestamp("created_at").toInstant(),
                    rs.getString("question"), rs.getBoolean("question_redacted"),
                    rs.getDate("as_of").toLocalDate(), rs.getString("mode"), json.readTree(rs.getString("retrieved")),
                    rs.getString("answer"), json.readTree(rs.getString("citations")), rs.getBoolean("refused"),
                    rs.getString("refusal_reason"), rs.getString("detail"), rs.getString("generator"),
                    rs.getString("corpus_version"), rs.getDouble("latency_ms"), rs.getBoolean("cached"));
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new SQLException("audit row has invalid JSON", e);
        }
    }

    @Override
    public String name() {
        return "postgres";
    }
}
