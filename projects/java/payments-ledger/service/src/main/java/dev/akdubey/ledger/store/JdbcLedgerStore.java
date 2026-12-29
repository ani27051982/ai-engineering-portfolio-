package dev.akdubey.ledger.store;

import dev.akdubey.ledger.ledger.Account;
import dev.akdubey.ledger.ledger.AccountBalance;
import dev.akdubey.ledger.ledger.AccountType;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.ledger.Direction;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.Posting;
import dev.akdubey.ledger.ledger.TransactionType;
import dev.akdubey.ledger.outbox.OutboxMessage;
import dev.akdubey.ledger.outbox.OutboxPublisher;
import dev.akdubey.ledger.payment.Merchant;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentEvent;
import dev.akdubey.ledger.payment.PaymentState;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Postgres implementation of {@link LedgerStore} on {@link JdbcClient}. Locking: payments and balance rows are
 * read with {@code SELECT ... FOR UPDATE}, several rows always in ascending id order, so two transactions touching
 * the same accounts queue instead of deadlocking. Updates carry an optimistic version check on top. The schema
 * itself (Flyway V1) re-checks the double-entry balance at commit and rejects any change to written postings.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcLedgerStore implements LedgerStore {

    /** pg_try_advisory_xact_lock key of the outbox relay ("ledgerJv" as a long), so one replica publishes at once. */
    static final long RELAY_LOCK_KEY = 0x6c65646765724a76L;

    /** Rows per JDBC batch. */
    private static final int BATCH = 1_000;

    private final JdbcClient jdbc;
    private final JdbcTemplate batches;
    private final TransactionTemplate tx;
    private final Clock clock;

    public JdbcLedgerStore(DataSource dataSource, PlatformTransactionManager transactionManager, Clock clock) {
        this.batches = new JdbcTemplate(dataSource);
        this.jdbc = JdbcClient.create(batches);
        this.tx = new TransactionTemplate(transactionManager);
        this.clock = clock;
    }

    // --- accounts and balances ---

    @Override
    public void insertAccount(Account a) {
        try {
            jdbc.sql("INSERT INTO accounts (id, code, type, currency, system, created_at) VALUES (?, ?, ?, ?, ?, ?)")
                    .params(a.id(), a.code(), a.type().name(), a.currency().name(), a.system(), utc(a.createdAt()))
                    .update();
            jdbc.sql("INSERT INTO account_balances (account_id, updated_at) VALUES (?, ?)")
                    .params(a.id(), utc(a.createdAt())).update();
        } catch (DuplicateKeyException e) {
            throw new DuplicateException("account " + a.code() + " " + a.currency() + " exists");
        }
    }

    private static final String ACCOUNT_COLUMNS = "id, code, type, currency, system, created_at";

    @Override
    public Optional<Account> findAccount(String id) {
        return jdbc.sql("SELECT " + ACCOUNT_COLUMNS + " FROM accounts WHERE id = ?").param(id)
                .query(JdbcLedgerStore::account).optional();
    }

    @Override
    public List<Account> listAccounts() {
        return jdbc.sql("SELECT " + ACCOUNT_COLUMNS + " FROM accounts ORDER BY currency, code")
                .query(JdbcLedgerStore::account).list();
    }

    @Override
    public Map<String, Account> findAccounts(Collection<String> ids) {
        Map<String, Account> found = new HashMap<>();
        jdbc.sql("SELECT " + ACCOUNT_COLUMNS + " FROM accounts WHERE id = ANY(?)").param(ids.toArray(String[]::new))
                .query(JdbcLedgerStore::account).list().forEach(a -> found.put(a.id(), a));
        return found;
    }

    @Override
    public Map<String, AccountBalance> lockBalances(Collection<String> accountIds) {
        Map<String, AccountBalance> locked = new TreeMap<>();
        // ORDER BY account_id: every transaction takes these row locks in the same order, so none can deadlock.
        jdbc.sql("""
                        SELECT account_id, debit_total, credit_total, version FROM account_balances
                        WHERE account_id = ANY(?) ORDER BY account_id FOR UPDATE""")
                .param(accountIds.stream().distinct().sorted().toArray(String[]::new))
                .query(JdbcLedgerStore::balance).list().forEach(b -> locked.put(b.accountId(), b));
        return locked;
    }

    @Override
    public void saveBalances(Collection<AccountBalance> balances) {
        Timestamp now = Timestamp.from(clock.instant());
        for (AccountBalance b : balances.stream().sorted((x, y) -> x.accountId().compareTo(y.accountId())).toList()) {
            int n = jdbc.sql("""
                            UPDATE account_balances SET debit_total = ?, credit_total = ?, version = version + 1,
                                   updated_at = ?
                            WHERE account_id = ? AND version = ?""")
                    .params(b.debitTotal(), b.creditTotal(), now, b.accountId(), b.version()).update();
            if (n != 1) {
                throw new ConcurrentUpdateException("balance of " + b.accountId() + " changed concurrently");
            }
        }
    }

    @Override
    public Optional<AccountBalance> balance(String accountId) {
        return jdbc.sql("SELECT account_id, debit_total, credit_total, version FROM account_balances WHERE account_id = ?")
                .param(accountId).query(JdbcLedgerStore::balance).optional();
    }

    @Override
    public Map<String, AccountBalance> allBalances() {
        Map<String, AccountBalance> all = new TreeMap<>();
        jdbc.sql("SELECT account_id, debit_total, credit_total, version FROM account_balances")
                .query(JdbcLedgerStore::balance).list().forEach(b -> all.put(b.accountId(), b));
        return all;
    }

    // --- journal ---

    @Override
    public void insertTransaction(LedgerTransaction t) {
        insertTransactions(List.of(t));
    }

    @Override
    public void insertTransactions(List<LedgerTransaction> transactions) {
        batch("""
                        INSERT INTO ledger_transactions (id, type, payment_id, description, created_at)
                        VALUES (?, ?, ?, ?, ?)""",
                transactions.stream().map(t -> new Object[] {t.id(), t.type().name(), t.paymentId(), t.description(),
                        utc(t.createdAt())}).toList());
        batch("""
                        INSERT INTO postings (transaction_id, account_id, currency, direction, amount, created_at)
                        VALUES (?, ?, ?, ?, ?, ?)""",
                transactions.stream().flatMap(t -> t.postings().stream().map(p -> new Object[] {t.id(), p.accountId(),
                        p.currency().name(), p.direction().name(), p.amount(), utc(p.createdAt())})).toList());
    }

    @Override
    public void checkJournalNow() {
        // Fires the deferred constraint triggers for the rows written so far; later rows are checked at commit again.
        batches.execute("SET CONSTRAINTS ALL IMMEDIATE");
        batches.execute("SET CONSTRAINTS ALL DEFERRED");
    }

    /** Runs one statement for many rows in batches of {@link #BATCH}; returns the update count of every row. */
    private int[] batch(String sql, List<Object[]> rows) {
        int[] counts = new int[rows.size()];
        for (int from = 0; from < rows.size(); from += BATCH) {
            List<Object[]> chunk = rows.subList(from, Math.min(rows.size(), from + BATCH));
            System.arraycopy(batches.batchUpdate(sql, chunk), 0, counts, from, chunk.size());
        }
        return counts;
    }

    @Override
    public Optional<LedgerTransaction> findTransaction(String id) {
        Optional<Object[]> head = jdbc.sql("SELECT id, type, payment_id, description, created_at FROM ledger_transactions WHERE id = ?")
                .param(id)
                .query((rs, i) -> new Object[] {rs.getString("id"), rs.getString("type"), rs.getString("payment_id"),
                        rs.getString("description"), instant(rs, "created_at")})
                .optional();
        return head.map(h -> new LedgerTransaction((String) h[0], TransactionType.valueOf((String) h[1]),
                (String) h[2], (String) h[3], (Instant) h[4],
                jdbc.sql("SELECT * FROM postings WHERE transaction_id = ? ORDER BY id").param(id)
                        .query(JdbcLedgerStore::posting).list()));
    }

    @Override
    public List<Posting> postingsForAccount(String accountId, int limit) {
        return jdbc.sql("SELECT * FROM postings WHERE account_id = ? ORDER BY id DESC LIMIT ?")
                .params(accountId, limit).query(JdbcLedgerStore::posting).list();
    }

    @Override
    public Map<String, long[]> postingTotalsByAccount() {
        Map<String, long[]> totals = new TreeMap<>();
        jdbc.sql("""
                        SELECT account_id,
                               coalesce(sum(amount) FILTER (WHERE direction = 'DEBIT'), 0) AS debits,
                               coalesce(sum(amount) FILTER (WHERE direction = 'CREDIT'), 0) AS credits
                        FROM postings GROUP BY account_id""")
                .query((rs, i) -> {
                    totals.put(rs.getString("account_id"), new long[] {rs.getLong("debits"), rs.getLong("credits")});
                    return null;
                }).list();
        return totals;
    }

    @Override
    public long transactionCount() {
        return jdbc.sql("SELECT count(*) FROM ledger_transactions").query(Long.class).single();
    }

    @Override
    public List<String> transactionIdsForPayment(String paymentId) {
        return jdbc.sql("SELECT id FROM ledger_transactions WHERE payment_id = ? ORDER BY seq").param(paymentId)
                .query(String.class).list();
    }

    // --- merchants ---

    @Override
    public void insertMerchant(Merchant m) {
        try {
            jdbc.sql("INSERT INTO merchants (id, name, fee_bps, fee_fixed, created_at) VALUES (?, ?, ?, ?, ?)")
                    .params(m.id(), m.name(), m.feeBps(), m.feeFixed(), utc(m.createdAt())).update();
        } catch (DuplicateKeyException e) {
            throw new DuplicateException("merchant " + m.id() + " exists");
        }
    }

    @Override
    public Optional<Merchant> findMerchant(String id) {
        return jdbc.sql("SELECT * FROM merchants WHERE id = ?").param(id).query(JdbcLedgerStore::merchant).optional();
    }

    @Override
    public List<Merchant> listMerchants() {
        return jdbc.sql("SELECT * FROM merchants ORDER BY id").query(JdbcLedgerStore::merchant).list();
    }

    // --- payments ---

    @Override
    public void insertPayment(Payment p) {
        try {
            jdbc.sql("""
                            INSERT INTO payments (id, merchant_id, amount, currency, state, authorized_amount,
                                captured_amount, refunded_amount, fee_amount, settled_amount, processor_ref,
                                customer_ref, description, failure_reason, version, created_at, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""")
                    .params(p.id(), p.merchantId(), p.amount(), p.currency().name(), p.state().name(),
                            p.authorizedAmount(), p.capturedAmount(), p.refundedAmount(), p.feeAmount(),
                            p.settledAmount(), p.processorRef(), p.customerRef(), p.description(), p.failureReason(),
                            p.version(), utc(p.createdAt()), utc(p.updatedAt()))
                    .update();
        } catch (DuplicateKeyException e) {
            throw new DuplicateException("payment " + p.id() + " exists");
        }
    }

    @Override
    public Optional<Payment> findPayment(String id) {
        return jdbc.sql("SELECT * FROM payments WHERE id = ?").param(id).query(JdbcLedgerStore::payment).optional();
    }

    @Override
    public Optional<Payment> lockPayment(String id) {
        return jdbc.sql("SELECT * FROM payments WHERE id = ? FOR UPDATE").param(id).query(JdbcLedgerStore::payment)
                .optional();
    }

    @Override
    public List<Payment> lockPayments(Collection<String> ids) {
        return jdbc.sql("SELECT * FROM payments WHERE id = ANY(?) ORDER BY id FOR UPDATE")
                .param(ids.stream().distinct().sorted().toArray(String[]::new))
                .query(JdbcLedgerStore::payment).list();
    }

    @Override
    public void updatePayment(Payment p) {
        updatePayments(List.of(p));
    }

    @Override
    public void updatePayments(List<Payment> payments) {
        int[] counts = batch("""
                        UPDATE payments SET state = ?, authorized_amount = ?, captured_amount = ?, refunded_amount = ?,
                            fee_amount = ?, settled_amount = ?, processor_ref = ?, failure_reason = ?, version = ?,
                            updated_at = ?
                        WHERE id = ? AND version = ?""",
                payments.stream().map(p -> new Object[] {p.state().name(), p.authorizedAmount(), p.capturedAmount(),
                        p.refundedAmount(), p.feeAmount(), p.settledAmount(), p.processorRef(), p.failureReason(),
                        p.version(), utc(p.updatedAt()), p.id(), p.version() - 1}).toList());
        for (int i = 0; i < counts.length; i++) {
            if (counts[i] != 1) {
                throw new ConcurrentUpdateException("payment " + payments.get(i).id() + " changed concurrently");
            }
        }
    }

    @Override
    public List<Payment> findPayments(Collection<String> ids) {
        return jdbc.sql("SELECT * FROM payments WHERE id = ANY(?)").param(ids.toArray(String[]::new))
                .query(JdbcLedgerStore::payment).list();
    }

    @Override
    public List<Payment> findPaymentsByProcessorRef(Collection<String> processorRefs) {
        return jdbc.sql("SELECT * FROM payments WHERE processor_ref = ANY(?)")
                .param(processorRefs.toArray(String[]::new)).query(JdbcLedgerStore::payment).list();
    }

    @Override
    public List<Payment> listPayments(PaymentState state, String merchantId, int limit) {
        return jdbc.sql("""
                        SELECT * FROM payments
                        WHERE (CAST(? AS text) IS NULL OR state = ?) AND (CAST(? AS text) IS NULL OR merchant_id = ?)
                        ORDER BY created_at DESC, id DESC LIMIT ?""")
                .params(state == null ? null : state.name(), state == null ? null : state.name(), merchantId,
                        merchantId, limit)
                .query(JdbcLedgerStore::payment).list();
    }

    @Override
    public List<Payment> paymentsInState(PaymentState state) {
        return jdbc.sql("SELECT * FROM payments WHERE state = ? ORDER BY id").param(state.name())
                .query(JdbcLedgerStore::payment).list();
    }

    @Override
    public Map<PaymentState, Long> paymentCountsByState() {
        Map<PaymentState, Long> counts = new EnumMap<>(PaymentState.class);
        jdbc.sql("SELECT state, count(*) AS n FROM payments GROUP BY state").query((rs, i) -> {
            counts.put(PaymentState.valueOf(rs.getString("state")), rs.getLong("n"));
            return null;
        }).list();
        return counts;
    }

    @Override
    public void insertPaymentEvent(PaymentEvent e) {
        insertPaymentEvents(List.of(e));
    }

    @Override
    public void insertPaymentEvents(List<PaymentEvent> events) {
        batch("""
                        INSERT INTO payment_events (id, payment_id, seq, from_state, to_state, amount,
                            ledger_transaction_id, reason, created_at, actor_id, actor_name)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                events.stream().map(e -> new Object[] {e.id(), e.paymentId(), e.seq(),
                        e.fromState() == null ? null : e.fromState().name(), e.toState().name(), e.amount(),
                        e.ledgerTransactionId(), e.reason(), utc(e.createdAt()), e.actorId(), e.actorName()}).toList());
    }

    @Override
    public List<PaymentEvent> paymentEvents(String paymentId) {
        return jdbc.sql("SELECT * FROM payment_events WHERE payment_id = ? ORDER BY seq").param(paymentId)
                .query((rs, i) -> {
                    String from = rs.getString("from_state");
                    return new PaymentEvent(rs.getObject("id", UUID.class), rs.getString("payment_id"),
                            rs.getInt("seq"), from == null ? null : PaymentState.valueOf(from),
                            PaymentState.valueOf(rs.getString("to_state")), rs.getLong("amount"),
                            rs.getString("ledger_transaction_id"), rs.getString("reason"), instant(rs, "created_at"),
                            rs.getString("actor_id"), rs.getString("actor_name"));
                }).list();
    }

    // --- reconciliations ---

    @Override
    public void lockSettlementFile(String fileSha256) {
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))::text").param("ledger-file:" + fileSha256)
                .query(String.class).single();
    }

    @Override
    public void insertReconciliation(ReconciliationRecord r) {
        try {
            jdbc.sql("""
                            INSERT INTO reconciliations (id, file_sha256, file_name, rows_in_file, report, created_at,
                                actor_id, actor_name)
                            VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?, ?, ?)""")
                    .params(r.id(), r.fileSha256(), r.fileName(), r.rowsInFile(), r.reportJson(), utc(r.createdAt()),
                            r.actorId(), r.actorName())
                    .update();
        } catch (DuplicateKeyException e) {
            throw new DuplicateException("reconciliation for file " + r.fileSha256() + " exists");
        }
    }

    private static final String RECONCILIATION_COLUMNS =
            "id, file_sha256, file_name, rows_in_file, report::text AS report, created_at, actor_id, actor_name";

    @Override
    public Optional<ReconciliationRecord> findReconciliation(String id) {
        return jdbc.sql("SELECT " + RECONCILIATION_COLUMNS + " FROM reconciliations WHERE id = ?").param(id)
                .query(JdbcLedgerStore::reconciliation).optional();
    }

    @Override
    public Optional<ReconciliationRecord> findReconciliationByHash(String fileSha256) {
        return jdbc.sql("SELECT " + RECONCILIATION_COLUMNS + " FROM reconciliations WHERE file_sha256 = ?")
                .param(fileSha256).query(JdbcLedgerStore::reconciliation).optional();
    }

    @Override
    public List<ReconciliationRecord> listReconciliations(int limit) {
        return jdbc.sql("""
                        SELECT id, file_sha256, file_name, rows_in_file, NULL AS report, created_at, actor_id, actor_name
                        FROM reconciliations ORDER BY created_at DESC LIMIT ?""")
                .param(limit).query(JdbcLedgerStore::reconciliation).list();
    }

    // --- outbox ---

    @Override
    public void append(List<Entry> entries) {
        OffsetDateTime now = utc(clock.instant());
        batch("""
                        INSERT INTO outbox (event_id, topic, event_type, partition_key, payload, created_at)
                        VALUES (CAST(? AS uuid), ?, ?, ?, CAST(? AS jsonb), ?)""",
                entries.stream().map(e -> new Object[] {e.eventId(), e.topic(), e.eventType(), e.key(), e.payload(),
                        now}).toList());
    }

    @Override
    public int relayBatch(int limit, Function<List<OutboxMessage>, OutboxPublisher.Result> publish) {
        Integer published = tx.execute(status -> {
            Boolean locked = jdbc.sql("SELECT pg_try_advisory_xact_lock(?)").param(RELAY_LOCK_KEY)
                    .query(Boolean.class).single();
            if (!Boolean.TRUE.equals(locked)) {
                return 0; // another replica's relay is publishing; per-key order needs a single publisher
            }
            List<OutboxMessage> batch = jdbc.sql("""
                            SELECT id, event_id::text AS event_id, topic, event_type, partition_key,
                                   payload::text AS payload, created_at
                            FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT ?""")
                    .param(limit)
                    .query((rs, i) -> new OutboxMessage(rs.getLong("id"), rs.getString("event_id"),
                            rs.getString("topic"), rs.getString("event_type"), rs.getString("partition_key"),
                            rs.getString("payload"), instant(rs, "created_at")))
                    .list();
            if (batch.isEmpty()) {
                return 0;
            }
            OutboxPublisher.Result result = publish.apply(batch);
            if (!result.publishedIds().isEmpty()) {
                jdbc.sql("UPDATE outbox SET published_at = ?, attempts = attempts + 1 WHERE id = ANY(?)")
                        .params(utc(clock.instant()), result.publishedIds().toArray(Long[]::new)).update();
            }
            if (result.failedId() != null) {
                String error = result.error() == null ? null
                        : result.error().substring(0, Math.min(500, result.error().length()));
                jdbc.sql("UPDATE outbox SET attempts = attempts + 1, last_error = ? WHERE id = ?")
                        .params(error, result.failedId()).update();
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
    public int purgePublished(Duration retention) {
        return jdbc.sql("DELETE FROM outbox WHERE published_at < ?").param(utc(clock.instant().minus(retention)))
                .update();
    }

    // --- mapping helpers ---

    private static Account account(ResultSet rs, int row) throws SQLException {
        return new Account(rs.getString("id"), rs.getString("code"), AccountType.valueOf(rs.getString("type")),
                CurrencyCode.valueOf(rs.getString("currency")), rs.getBoolean("system"), instant(rs, "created_at"));
    }

    private static AccountBalance balance(ResultSet rs, int row) throws SQLException {
        return new AccountBalance(rs.getString("account_id"), rs.getLong("debit_total"), rs.getLong("credit_total"),
                rs.getLong("version"));
    }

    private static Posting posting(ResultSet rs, int row) throws SQLException {
        return new Posting(rs.getLong("id"), rs.getString("transaction_id"), rs.getString("account_id"),
                CurrencyCode.valueOf(rs.getString("currency")), Direction.valueOf(rs.getString("direction")),
                rs.getLong("amount"), instant(rs, "created_at"));
    }

    private static Merchant merchant(ResultSet rs, int row) throws SQLException {
        return new Merchant(rs.getString("id"), rs.getString("name"), rs.getInt("fee_bps"), rs.getLong("fee_fixed"),
                instant(rs, "created_at"));
    }

    private static Payment payment(ResultSet rs, int row) throws SQLException {
        return new Payment(rs.getString("id"), rs.getString("merchant_id"), rs.getLong("amount"),
                CurrencyCode.valueOf(rs.getString("currency")), PaymentState.valueOf(rs.getString("state")),
                rs.getLong("authorized_amount"), rs.getLong("captured_amount"), rs.getLong("refunded_amount"),
                rs.getLong("fee_amount"), rs.getLong("settled_amount"), rs.getString("processor_ref"),
                rs.getString("customer_ref"), rs.getString("description"), rs.getString("failure_reason"),
                rs.getLong("version"), instant(rs, "created_at"), instant(rs, "updated_at"));
    }

    private static ReconciliationRecord reconciliation(ResultSet rs, int row) throws SQLException {
        return new ReconciliationRecord(rs.getString("id"), rs.getString("file_sha256"), rs.getString("file_name"),
                rs.getInt("rows_in_file"), rs.getString("report"), instant(rs, "created_at"), rs.getString("actor_id"),
                rs.getString("actor_name"));
    }

    static OffsetDateTime utc(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime t = rs.getObject(column, OffsetDateTime.class);
        return t == null ? null : t.toInstant();
    }

}
