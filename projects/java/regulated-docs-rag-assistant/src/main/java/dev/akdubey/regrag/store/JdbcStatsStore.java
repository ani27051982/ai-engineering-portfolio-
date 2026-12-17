package dev.akdubey.regrag.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres statistics. The event id goes into {@code processed_events} in the same transaction as the counter
 * updates, so a redelivered event (consumer crash after the commit, before the offset commit) changes nothing.
 *
 * @author Animesh Kumar Dubey
 */
public final class JdbcStatsStore implements StatsStore {

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    public JdbcStatsStore(JdbcTemplate jdbc, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.tx = tx;
    }

    @Override
    public boolean apply(String eventId, JsonNode event) {
        Boolean applied = tx.execute(status -> applyInCurrentTransaction(eventId, event));
        return Boolean.TRUE.equals(applied);
    }

    /** For callers that already hold a transaction (the audit store when Kafka is off). */
    boolean applyInCurrentTransaction(String eventId, JsonNode event) {
        int inserted = jdbc.update("INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING",
                eventId);
        if (inserted == 0) {
            return false;
        }
        StatsStore.deltas(event).forEach((key, d) -> {
            int colon = key.lastIndexOf(':');
            jdbc.update("""
                    INSERT INTO doc_answer_stats (doc_id, version, retrieved, cited, answered, refused)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT (doc_id, version) DO UPDATE SET
                        retrieved = doc_answer_stats.retrieved + EXCLUDED.retrieved,
                        cited = doc_answer_stats.cited + EXCLUDED.cited,
                        answered = doc_answer_stats.answered + EXCLUDED.answered,
                        refused = doc_answer_stats.refused + EXCLUDED.refused,
                        updated_at = now()
                    """, key.substring(0, colon), key.substring(colon + 1), d[0], d[1], d[2], d[3]);
        });
        if (event.path("refused").asBoolean()) {
            jdbc.update("""
                    INSERT INTO refusal_stats (reason, total) VALUES (?, 1)
                    ON CONFLICT (reason) DO UPDATE SET total = refusal_stats.total + 1
                    """, event.path("refusal_reason").asText());
        }
        return true;
    }

    @Override
    public List<DocStat> docStats() {
        return jdbc.query("SELECT doc_id, version, retrieved, cited, answered, refused FROM doc_answer_stats "
                + "ORDER BY doc_id, version", (rs, i) -> new DocStat(rs.getString(1), rs.getString(2), rs.getLong(3),
                rs.getLong(4), rs.getLong(5), rs.getLong(6)));
    }

    @Override
    public Map<String, Long> refusalStats() {
        Map<String, Long> out = new LinkedHashMap<>();
        jdbc.query("SELECT reason, total FROM refusal_stats ORDER BY reason",
                rs -> {
                    out.put(rs.getString(1), rs.getLong(2));
                });
        return out;
    }
}
