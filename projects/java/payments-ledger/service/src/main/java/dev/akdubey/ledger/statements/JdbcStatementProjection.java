package dev.akdubey.ledger.statements;

import dev.akdubey.ledger.events.PaymentEventMessage;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Statements in Postgres ({@code merchant_statements}, {@code processed_events}). One transaction per event:
 * insert the event id (ON CONFLICT DO NOTHING tells a redelivery apart), then upsert the day's row. The consumer
 * commits its offset only after this transaction commits.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcStatementProjection implements StatementProjection {

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final Clock clock;

    public JdbcStatementProjection(DataSource dataSource, PlatformTransactionManager transactionManager, Clock clock) {
        this.jdbc = JdbcClient.create(dataSource);
        this.tx = new TransactionTemplate(transactionManager);
        this.clock = clock;
    }

    @Override
    public Result apply(PaymentEventMessage event, String consumerGroup) {
        StatementDelta d = StatementDelta.of(event);
        OffsetDateTime now = OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC);
        return tx.execute(status -> {
            int fresh = jdbc.sql("""
                            INSERT INTO processed_events (consumer_group, event_id, processed_at)
                            VALUES (?, CAST(? AS uuid), ?) ON CONFLICT DO NOTHING""")
                    .params(consumerGroup, event.eventId(), now).update();
            if (fresh == 0) {
                return Result.DUPLICATE;
            }
            jdbc.sql("""
                            INSERT INTO merchant_statements AS s (merchant_id, day, currency, authorized_count,
                                authorized_amount, captured_count, captured_amount, fee_amount, refunded_amount,
                                settled_amount, voided_count, failed_count, events, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                            ON CONFLICT (merchant_id, day, currency) DO UPDATE SET
                                authorized_count = s.authorized_count + EXCLUDED.authorized_count,
                                authorized_amount = s.authorized_amount + EXCLUDED.authorized_amount,
                                captured_count = s.captured_count + EXCLUDED.captured_count,
                                captured_amount = s.captured_amount + EXCLUDED.captured_amount,
                                fee_amount = s.fee_amount + EXCLUDED.fee_amount,
                                refunded_amount = s.refunded_amount + EXCLUDED.refunded_amount,
                                settled_amount = s.settled_amount + EXCLUDED.settled_amount,
                                voided_count = s.voided_count + EXCLUDED.voided_count,
                                failed_count = s.failed_count + EXCLUDED.failed_count,
                                events = s.events + 1,
                                updated_at = EXCLUDED.updated_at""")
                    .params(d.merchantId(), d.day(), d.currency(), d.authorizedCount(), d.authorizedAmount(),
                            d.capturedCount(), d.capturedAmount(), d.feeAmount(), d.refundedAmount(),
                            d.settledAmount(), d.voidedCount(), d.failedCount(), now)
                    .update();
            return Result.APPLIED;
        });
    }

    @Override
    public List<MerchantStatement> statements(String merchantId) {
        return jdbc.sql("""
                        SELECT merchant_id, day, currency, authorized_count, authorized_amount, captured_count,
                               captured_amount, fee_amount, refunded_amount, settled_amount, voided_count,
                               failed_count, events
                        FROM merchant_statements WHERE merchant_id = ? ORDER BY day DESC, currency""")
                .param(merchantId)
                .query((rs, i) -> new MerchantStatement(rs.getString("merchant_id"),
                        rs.getObject("day", java.time.LocalDate.class), rs.getString("currency"),
                        rs.getInt("authorized_count"), rs.getLong("authorized_amount"), rs.getInt("captured_count"),
                        rs.getLong("captured_amount"), rs.getLong("fee_amount"), rs.getLong("refunded_amount"),
                        rs.getLong("settled_amount"), rs.getInt("voided_count"), rs.getInt("failed_count"),
                        rs.getInt("events")))
                .list();
    }

    @Override
    public long processedCount(String consumerGroup) {
        return jdbc.sql("SELECT count(*) FROM processed_events WHERE consumer_group = ?").param(consumerGroup)
                .query(Long.class).single();
    }
}
