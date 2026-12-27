package dev.akdubey.ledger.idempotency;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Idempotency keys in the {@code idempotency_keys} table. {@link #begin} runs in its own short transaction
 * (REQUIRES_NEW), so the IN_PROGRESS row is visible to concurrent requests at once; the primary key on
 * (scope, key) decides which of several simultaneous first requests runs. {@link #renew} also has its own, on the
 * heartbeat's connection. {@link #complete} joins the caller's transaction and is fenced by the lock token.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcIdempotencyStore implements IdempotencyStore {

    private static final String COLUMNS = "scope, idem_key, method, path, request_hash, status, response_status, "
            + "response_body, lock_token, created_at, locked_at, expires_at";

    private final JdbcClient jdbc;
    private final TransactionTemplate own;

    public JdbcIdempotencyStore(DataSource dataSource, PlatformTransactionManager transactionManager) {
        this.jdbc = JdbcClient.create(dataSource);
        this.own = new TransactionTemplate(transactionManager);
        own.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Override
    public Begin begin(String scope, String key, String method, String path, String requestHash, Instant now,
                       Duration ttl, Duration lockTimeout, String newToken) {
        return own.execute(status -> {
            // An expired key counts as absent: delete it first so the insert below can win.
            jdbc.sql("DELETE FROM idempotency_keys WHERE scope = ? AND idem_key = ? AND expires_at <= ?")
                    .params(scope, key, utc(now)).update();
            int inserted = jdbc.sql("""
                            INSERT INTO idempotency_keys (scope, idem_key, method, path, request_hash, status,
                                                          lock_token, created_at, locked_at, expires_at)
                            VALUES (?, ?, ?, ?, ?, 'IN_PROGRESS', ?, ?, ?, ?)
                            ON CONFLICT (scope, idem_key) DO NOTHING""")
                    .params(scope, key, method, path, requestHash, newToken, utc(now), utc(now), utc(now.plus(ttl)))
                    .update();
            if (inserted == 1) {
                return new Started(newToken, false, now.plus(ttl));
            }
            // Crash recovery: same request, still IN_PROGRESS, lock older than the timeout. The conditional update
            // lets exactly one of several retrying clients take the key over.
            Optional<Instant> takenOver = jdbc.sql("""
                            UPDATE idempotency_keys SET lock_token = ?, locked_at = ?
                            WHERE scope = ? AND idem_key = ? AND status = 'IN_PROGRESS' AND request_hash = ?
                              AND locked_at <= ?
                            RETURNING expires_at""")
                    .params(newToken, utc(now), scope, key, requestHash, utc(now.minus(lockTimeout)))
                    .query((rs, i) -> instant(rs, "expires_at")).optional();
            if (takenOver.isPresent()) {
                return new Started(newToken, true, takenOver.get());
            }
            Optional<IdempotencyRecord> existing = jdbc.sql("SELECT " + COLUMNS
                            + " FROM idempotency_keys WHERE scope = ? AND idem_key = ?")
                    .params(scope, key).query(JdbcIdempotencyStore::record).optional();
            // The row can only vanish in between if its owner released it after a 5xx; report it as in progress,
            // the client's retry will then start fresh.
            return new Existing(existing.orElseGet(() -> new IdempotencyRecord(scope, key, method, path, requestHash,
                    IdempotencyRecord.Status.IN_PROGRESS, null, null, "", now, now, now.plus(ttl))));
        });
    }

    @Override
    public boolean renew(String scope, String key, String lockToken, Instant now) {
        Integer renewed = own.execute(status -> jdbc.sql("""
                        UPDATE idempotency_keys SET locked_at = ?
                        WHERE scope = ? AND idem_key = ? AND lock_token = ? AND status = 'IN_PROGRESS'""")
                .params(utc(now), scope, key, lockToken).update());
        return Integer.valueOf(1).equals(renewed);
    }

    @Override
    public boolean complete(String scope, String key, String lockToken, StoredResponse response, Instant now) {
        return jdbc.sql("""
                        UPDATE idempotency_keys SET status = 'COMPLETED', response_status = ?, response_body = ?
                        WHERE scope = ? AND idem_key = ? AND lock_token = ? AND status = 'IN_PROGRESS'""")
                .params(response.status(), response.body(), scope, key, lockToken).update() == 1;
    }

    @Override
    public void release(String scope, String key, String lockToken) {
        own.executeWithoutResult(status -> jdbc.sql("""
                        DELETE FROM idempotency_keys
                        WHERE scope = ? AND idem_key = ? AND lock_token = ? AND status = 'IN_PROGRESS'""")
                .params(scope, key, lockToken).update());
    }

    @Override
    public int purgeExpired(Instant now) {
        return jdbc.sql("DELETE FROM idempotency_keys WHERE expires_at <= ?").param(utc(now)).update();
    }

    private static IdempotencyRecord record(ResultSet rs, int row) throws SQLException {
        int responseStatus = rs.getInt("response_status");
        Integer status = rs.wasNull() ? null : responseStatus;
        return new IdempotencyRecord(rs.getString("scope"), rs.getString("idem_key"), rs.getString("method"),
                rs.getString("path"), rs.getString("request_hash"),
                IdempotencyRecord.Status.valueOf(rs.getString("status")), status,
                rs.getString("response_body"), rs.getString("lock_token"), instant(rs, "created_at"),
                instant(rs, "locked_at"), instant(rs, "expires_at"));
    }

    private static OffsetDateTime utc(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime t = rs.getObject(column, OffsetDateTime.class);
        return t == null ? null : t.toInstant();
    }
}
