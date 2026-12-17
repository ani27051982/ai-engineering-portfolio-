package dev.frauddecisioning.messaging;

import dev.frauddecisioning.decision.Decision;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres projection for the review notifier. The processed_events insert and the case change share one
 * transaction: either both happen or neither, so the dedupe record can never claim an event whose effect was lost.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcCaseNotifications implements CaseNotifications {

    private static final String COLUMNS =
            "transaction_id, account_id, status, score, reasons, opened_at, outcome, closed_at";

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;

    public JdbcCaseNotifications(DataSource dataSource, PlatformTransactionManager transactionManager) {
        this.jdbc = JdbcClient.create(dataSource);
        this.tx = new TransactionTemplate(transactionManager);
    }

    @Override
    public Result apply(DecisionEventMessage e, String consumerGroup) {
        return tx.execute(status -> {
            int fresh = jdbc.sql("INSERT INTO processed_events (consumer_group, event_id) VALUES (?, ?) "
                            + "ON CONFLICT DO NOTHING")
                    .params(consumerGroup, UUID.fromString(e.eventId()))
                    .update();
            if (fresh == 0) {
                return Result.DUPLICATE;
            }
            OffsetDateTime at = OffsetDateTime.ofInstant(Instant.parse(e.occurredAt()), ZoneOffset.UTC);
            if ("DECISION".equals(e.eventType())) {
                if (!"REVIEW".equals(e.decision())) {
                    return Result.IGNORED;
                }
                jdbc.sql("""
                                INSERT INTO case_notifications (transaction_id, account_id, status, score, reasons,
                                    opened_at)
                                VALUES (?, ?, 'OPEN', ?, ?, ?)
                                ON CONFLICT (transaction_id) DO NOTHING""")
                        .params(e.transactionId(), e.accountId(), new SqlParameterValue(Types.DOUBLE, e.score()),
                                e.reasons().toArray(String[]::new), at)
                        .update();
                return Result.APPLIED;
            }
            jdbc.sql("""
                            INSERT INTO case_notifications (transaction_id, account_id, status, outcome, closed_at)
                            VALUES (?, ?, 'CLOSED', ?, ?)
                            ON CONFLICT (transaction_id) DO UPDATE
                            SET status = 'CLOSED', outcome = EXCLUDED.outcome, closed_at = EXCLUDED.closed_at,
                                updated_at = now()""")
                    .params(e.transactionId(), e.accountId(), e.decision(), at)
                    .update();
            return Result.APPLIED;
        });
    }

    @Override
    public List<CaseNotification> list(Optional<CaseNotification.Status> status) {
        if (status.isPresent()) {
            return jdbc.sql("SELECT " + COLUMNS + " FROM case_notifications WHERE status = ? "
                            + "ORDER BY transaction_id LIMIT 1000")
                    .param(status.get().name())
                    .query(JdbcCaseNotifications::map)
                    .list();
        }
        return jdbc.sql("SELECT " + COLUMNS + " FROM case_notifications ORDER BY transaction_id LIMIT 1000")
                .query(JdbcCaseNotifications::map)
                .list();
    }

    @Override
    public Optional<CaseNotification> find(String transactionId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM case_notifications WHERE transaction_id = ?")
                .param(transactionId)
                .query(JdbcCaseNotifications::map)
                .optional();
    }

    private static CaseNotification map(ResultSet rs, int row) throws SQLException {
        double score = rs.getDouble("score");
        Double nullableScore = rs.wasNull() ? null : score;
        Array reasons = rs.getArray("reasons");
        String outcome = rs.getString("outcome");
        return new CaseNotification(rs.getString("transaction_id"), rs.getString("account_id"),
                CaseNotification.Status.valueOf(rs.getString("status")), nullableScore,
                reasons == null ? List.of() : Arrays.asList((String[]) reasons.getArray()),
                instant(rs, "opened_at"), outcome == null ? null : Decision.valueOf(outcome), instant(rs, "closed_at"));
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}
