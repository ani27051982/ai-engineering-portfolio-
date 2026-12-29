package dev.frauddecisioning.store;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.ScoreResponse;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.decision.TransactionConflictException;
import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.outbox.Outbox;
import dev.frauddecisioning.outbox.OutboxMessage;
import dev.frauddecisioning.outbox.OutboxPublisher;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.Reviewer;
import dev.frauddecisioning.review.ReviewQueue;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres system of record. Every write that produces an event inserts the event into the outbox table in the
 * same transaction, so a decision is never stored without its event and an event never exists without its
 * decision. The outbox relay (with the {@code kafka} profile) publishes the rows; Kafka is never called here.
 *
 * <p>Idempotency: {@code decisions.transaction_id} is the primary key and the insert is
 * {@code ON CONFLICT DO NOTHING}; the loser of a race between replicas reads back and returns the winner's row.
 * All SQL is parameterized.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcDecisionStore implements DecisionStore, Outbox {

    /** Key of the transaction scoped advisory lock that makes exactly one relay publish at a time. */
    static final long RELAY_LOCK_KEY = 0x6672617564L; // "fraud"

    /**
     * First key of the advisory lock per account (the second is the account's hash; two-key locks are a key space of
     * their own). Held from before the outbox insert to the commit, so an account's rows become visible to the relay
     * in id order.
     */
    private static final int ACCOUNT_LOCK_CLASS = 1;

    private static final String TRANSACTION_COLUMNS = "transaction_id, account_id, amount, currency, "
            + "merchant_category, country, device_id, event_time";
    private static final String REVIEW_COLUMNS = "transaction_id, account_id, amount, currency, score, reasons, "
            + "created_at, status, outcome, note, resolved_at, reviewer_name";

    private final JdbcClient jdbc;
    private final JdbcTemplate streaming;
    private final TransactionTemplate tx;
    private final MessageCodec codec;
    private final Clock clock;

    public JdbcDecisionStore(DataSource dataSource, PlatformTransactionManager transactionManager, MessageCodec codec,
                             Clock clock) {
        this.jdbc = JdbcClient.create(dataSource);
        this.streaming = new JdbcTemplate(dataSource);
        this.streaming.setFetchSize(1_000);
        this.tx = new TransactionTemplate(transactionManager);
        this.codec = codec;
        this.clock = clock;
    }

    @Override
    public boolean durable() {
        return true;
    }

    @Override
    public Optional<ScoreResponse> findDecision(Transaction t) {
        return jdbc.sql("SELECT " + TRANSACTION_COLUMNS + ", decision, score, reasons, model_version, latency_ms, "
                        + "fallback_used FROM decisions WHERE transaction_id = ?")
                .param(t.transactionId())
                .query((rs, i) -> {
                    if (!transaction(rs).sameAs(t)) {
                        throw new TransactionConflictException(t.transactionId());
                    }
                    return new ScoreResponse(rs.getString("transaction_id"),
                            Decision.valueOf(rs.getString("decision")), nullableDouble(rs, "score"),
                            textArray(rs, "reasons"), rs.getString("model_version"), rs.getDouble("latency_ms"),
                            rs.getBoolean("fallback_used"));
                })
                .optional();
    }

    @Override
    public Optional<ScoreResponse> recordDecision(Transaction t, ScoreResponse r) {
        Instant now = clock.instant();
        Boolean inserted = tx.execute(status -> {
            lockAccount(t.accountId());
            int rows = jdbc.sql("""
                            INSERT INTO decisions (transaction_id, account_id, amount, currency, merchant_category,
                                country, device_id, event_time, decision, score, reasons, fallback_used, model_version,
                                latency_ms, decided_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT (transaction_id) DO NOTHING""")
                    .params(t.transactionId(), t.accountId(), t.amount(), t.currency(), t.merchantCategory(),
                            t.country(), t.deviceId(), utc(t.timestamp()), r.decision().name(),
                            new SqlParameterValue(Types.DOUBLE, r.score()), r.reasons().toArray(String[]::new),
                            r.fallbackUsed(), r.modelVersion(), r.latencyMs(), utc(now))
                    .update();
            if (rows == 0) {
                return false;
            }
            if (r.decision() == Decision.REVIEW) {
                jdbc.sql("""
                                INSERT INTO review_cases (transaction_id, account_id, amount, currency, score, reasons,
                                    created_at, status)
                                VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING')""")
                        .params(t.transactionId(), t.accountId(), t.amount(), t.currency(),
                                new SqlParameterValue(Types.DOUBLE, r.score()), r.reasons().toArray(String[]::new),
                                utc(now))
                        .update();
            }
            insertOutbox(new DecisionEvent(0, DecisionEvent.Type.DECISION, now, t.transactionId(), t.accountId(), t,
                    r.decision(), r.score(), r.reasons(), r.fallbackUsed(), r.modelVersion()));
            return true;
        });
        if (Boolean.TRUE.equals(inserted)) {
            return Optional.empty();
        }
        return Optional.of(findDecision(t).orElseThrow(
                () -> new IllegalStateException("Decision " + t.transactionId() + " conflicted but is not readable")));
    }

    private void lockAccount(String accountId) {
        jdbc.sql("SELECT pg_advisory_xact_lock(?, hashtext(?))").params(ACCOUNT_LOCK_CLASS, accountId)
                .query((rs, i) -> 0).single();
    }

    private void insertOutbox(DecisionEvent event) {
        String payload = codec.encodeDecisionEvent(event);
        jdbc.sql("""
                        INSERT INTO outbox (event_id, event_type, transaction_id, partition_key, payload, created_at)
                        VALUES (?, ?, ?, ?, ?::jsonb, ?)""")
                .params(MessageCodec.eventId(event.type(), event.transactionId()), event.type().name(),
                        event.transactionId(), event.accountId(), payload, utc(event.recordedAt()))
                .update();
    }

    @Override
    public ReviewCase resolveReview(String transactionId, Decision outcome, String note, Reviewer by) {
        if (outcome == Decision.REVIEW) {
            throw new IllegalArgumentException("A review must resolve to APPROVE or DECLINE");
        }
        Instant now = clock.instant();
        return tx.execute(status -> {
            Optional<ReviewCase> updated = jdbc.sql("UPDATE review_cases SET status = 'RESOLVED', outcome = ?, "
                            + "note = ?, resolved_at = ?, reviewer_id = ?, reviewer_name = ? WHERE transaction_id = ? AND status = 'PENDING' "
                            + "RETURNING " + REVIEW_COLUMNS)
                    .params(outcome.name(), new SqlParameterValue(Types.VARCHAR, note), utc(now), by.id(),
                            new SqlParameterValue(Types.VARCHAR, by.name()), transactionId)
                    .query(JdbcDecisionStore::reviewCase)
                    .optional();
            if (updated.isEmpty()) {
                if (findReview(transactionId).isPresent()) {
                    throw new ReviewQueue.AlreadyResolvedException(transactionId);
                }
                throw new ReviewQueue.NotFoundException(transactionId);
            }
            ReviewCase resolved = updated.get();
            lockAccount(resolved.accountId());
            insertOutbox(new DecisionEvent(0, DecisionEvent.Type.REVIEW_RESOLVED, now, transactionId,
                    resolved.accountId(), null, outcome, null, List.of(), false, null));
            return resolved;
        });
    }

    @Override
    public Optional<ReviewCase> findReview(String transactionId) {
        return jdbc.sql("SELECT " + REVIEW_COLUMNS + " FROM review_cases WHERE transaction_id = ?")
                .param(transactionId)
                .query(JdbcDecisionStore::reviewCase)
                .optional();
    }

    @Override
    public List<ReviewCase> reviews(Optional<ReviewCase.Status> status) {
        // The conditions are literals, so the partial index of each status serves its query.
        String rows = status.map(s -> switch (s) {
            case PENDING -> "WHERE status = 'PENDING' ORDER BY created_at, transaction_id";
            case RESOLVED -> "WHERE status = 'RESOLVED' ORDER BY resolved_at DESC, transaction_id DESC";
        }).orElse("ORDER BY created_at DESC, transaction_id DESC");
        return jdbc.sql("SELECT " + REVIEW_COLUMNS + " FROM review_cases " + rows + " LIMIT " + LIST_LIMIT)
                .query(JdbcDecisionStore::reviewCase)
                .list();
    }

    @Override
    public long pendingReviews() {
        return jdbc.sql("SELECT count(*) FROM review_cases WHERE status = 'PENDING'").query(Long.class).single();
    }

    @Override
    public List<DecisionEvent> recentEvents(int limit) {
        List<DecisionEvent> events = new ArrayList<>(jdbc.sql(
                        "SELECT id, payload::text AS payload FROM outbox ORDER BY id DESC LIMIT ?")
                .param(limit)
                .query((rs, i) -> codec.toEvent(rs.getLong("id"), codec.decodeDecisionEvent(rs.getString("payload"))))
                .list());
        Collections.reverse(events);
        return events;
    }

    /** Streams the decisions table in insertion order with a server side cursor (1,000 rows per fetch). */
    @Override
    public void forEachDecidedTransaction(Consumer<Transaction> consumer) {
        tx.executeWithoutResult(status -> streaming.query(
                "SELECT " + TRANSACTION_COLUMNS + " FROM decisions ORDER BY seq",
                rs -> {
                    consumer.accept(transaction(rs));
                }));
    }

    // --- Outbox ---

    @Override
    public int relayBatch(int limit, OutboxPublisher publisher) {
        Integer published = tx.execute(status -> {
            Boolean locked = jdbc.sql("SELECT pg_try_advisory_xact_lock(?)").param(RELAY_LOCK_KEY)
                    .query(Boolean.class).single();
            if (!Boolean.TRUE.equals(locked)) {
                return 0; // another replica's relay is publishing; ordering needs a single publisher
            }
            List<OutboxMessage> batch = jdbc.sql("""
                            SELECT id, event_id::text AS event_id, event_type, transaction_id, partition_key,
                                   payload::text AS payload
                            FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT ?""")
                    .param(limit)
                    .query((rs, i) -> new OutboxMessage(rs.getLong("id"), rs.getString("event_id"),
                            rs.getString("event_type"), rs.getString("transaction_id"), rs.getString("partition_key"),
                            rs.getString("payload")))
                    .list();
            if (batch.isEmpty()) {
                return 0;
            }
            OutboxPublisher.Result result = publisher.publish(batch);
            if (!result.publishedIds().isEmpty()) {
                jdbc.sql("UPDATE outbox SET published_at = ?, attempts = attempts + 1 WHERE id = ANY(?)")
                        .params(utc(clock.instant()), result.publishedIds().toArray(Long[]::new))
                        .update();
            }
            if (result.failedId() != null) {
                jdbc.sql("UPDATE outbox SET attempts = attempts + 1, last_error = ? WHERE id = ?")
                        .params(truncate(result.error()), result.failedId())
                        .update();
            }
            return result.publishedIds().size();
        });
        return published == null ? 0 : published;
    }

    @Override
    public long pendingCount() {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL").query(Long.class).single();
    }

    @Override
    public int purgePublished(Duration olderThan) {
        return jdbc.sql("DELETE FROM outbox WHERE published_at < ?")
                .param(utc(clock.instant().minus(olderThan)))
                .update();
    }

    // --- mapping helpers ---

    private static Transaction transaction(ResultSet rs) throws SQLException {
        return new Transaction(rs.getString("transaction_id"), rs.getString("account_id"),
                rs.getBigDecimal("amount"), rs.getString("currency"), rs.getString("merchant_category"),
                rs.getString("country"), rs.getString("device_id"), instant(rs, "event_time"));
    }

    private static ReviewCase reviewCase(ResultSet rs, int row) throws SQLException {
        String outcome = rs.getString("outcome");
        return new ReviewCase(rs.getString("transaction_id"), rs.getString("account_id"), rs.getBigDecimal("amount"),
                rs.getString("currency"), nullableDouble(rs, "score"), textArray(rs, "reasons"),
                instant(rs, "created_at"), ReviewCase.Status.valueOf(rs.getString("status")),
                outcome == null ? null : Decision.valueOf(outcome), rs.getString("note"), instant(rs, "resolved_at"),
                rs.getString("reviewer_name"));
    }

    private static OffsetDateTime utc(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    private static Double nullableDouble(ResultSet rs, String column) throws SQLException {
        double value = rs.getDouble(column);
        return rs.wasNull() ? null : value;
    }

    private static List<String> textArray(ResultSet rs, String column) throws SQLException {
        Array array = rs.getArray(column);
        return array == null ? List.of() : Arrays.asList((String[]) array.getArray());
    }

    private static String truncate(String error) {
        return error == null || error.length() <= 1000 ? error : error.substring(0, 1000);
    }
}
