package dev.akdubey.ledger.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.idempotency.JdbcIdempotencyStore;
import dev.akdubey.ledger.idempotency.RequestHasher;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.StoredResponse;
import dev.akdubey.ledger.ledger.AccountIds;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.outbox.OutboxMessage;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentState;
import dev.akdubey.ledger.regression.ReconciliationGoldenTest;
import dev.akdubey.ledger.regression.RegressionScenario;
import dev.akdubey.ledger.statements.JdbcStatementProjection;
import dev.akdubey.ledger.store.JdbcLedgerStore;
import dev.akdubey.ledger.store.SpringTransactor;
import dev.akdubey.ledger.support.MutableClock;
import dev.akdubey.ledger.support.TestLedger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The ledger on a real Postgres (DATABASE_URL), driven without Spring: migrations and system account ids, the
 * database triggers that keep the journal balanced and append-only, the full regression scenario producing the
 * same goldens as the in-memory store, and idempotency keys under concurrency and after a crash. Every test gets
 * its own schema it_<run>_<n>, dropped afterwards.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
class PostgresLedgerIT {

    static final String RUN = IntegrationSupport.runId();
    private static int counter;

    private final List<HikariDataSource> opened = new ArrayList<>();
    private final List<String> schemas = new ArrayList<>();
    private HikariDataSource ds;
    private JdbcTemplate jdbc;

    @AfterEach
    void dropSchemas() {
        for (int i = 0; i < opened.size(); i++) {
            IntegrationSupport.dropSchema(opened.get(i), schemas.get(i));
            opened.get(i).close();
        }
    }

    /** A freshly migrated schema and a backend over it. */
    private Function<MutableClock, TestLedger.Backend> postgres() {
        String schema = "it_" + RUN + "_" + (++counter);
        ds = IntegrationSupport.dataSource(schema);
        opened.add(ds);
        schemas.add(schema);
        IntegrationSupport.migrate(ds, schema);
        jdbc = new JdbcTemplate(ds);
        var txm = IntegrationSupport.txManager(ds);
        return clock -> new TestLedger.Backend(new JdbcLedgerStore(ds, txm, clock), new SpringTransactor(txm),
                new JdbcIdempotencyStore(ds, txm), new JdbcStatementProjection(ds, txm, clock),
                () -> jdbc.query("SELECT id, event_id, topic, event_type, partition_key, payload::text AS payload,"
                        + " created_at FROM outbox ORDER BY id", (rs, i) -> new OutboxMessage(rs.getLong("id"),
                        rs.getString("event_id"), rs.getString("topic"), rs.getString("event_type"),
                        rs.getString("partition_key"), rs.getString("payload"),
                        rs.getTimestamp("created_at").toInstant())));
    }

    @Test
    void migrationsCreateTheSystemAccountsWithTheIdsTheServiceComputes() {
        postgres();
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT id, code, currency FROM accounts WHERE system ORDER BY code, currency");
        assertThat(rows).hasSize(5 * 4);
        for (Map<String, Object> row : rows) {
            CurrencyCode currency = CurrencyCode.valueOf(((String) row.get("currency")).trim());
            assertThat(row.get("id")).as("%s %s", row.get("code"), currency)
                    .isEqualTo(AccountIds.of((String) row.get("code"), currency));
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM account_balances", Long.class)).isEqualTo(20L);
    }

    @Test
    void theDatabaseRejectsAnUnbalancedTransactionAndAnyChangeToPostings() {
        TestLedger t = new TestLedger(7L, postgres());
        t.payments.createMerchant("blue-heron-books", "Blue Heron Books", 290, 30L);
        Payment p = t.payments.create(t.payment("blue-heron-books", 10_000, "USD", "c1", true));
        TransactionTemplate tx = new TransactionTemplate(IntegrationSupport.txManager(ds));
        String cash = AccountIds.of(AccountIds.CASH_CLEARING, CurrencyCode.USD);
        String fees = AccountIds.of(AccountIds.REVENUE_FEES, CurrencyCode.USD);

        assertThatThrownBy(() -> tx.executeWithoutResult(s -> {
            jdbc.update("INSERT INTO ledger_transactions (id, type, description) VALUES ('ltx_bad', 'MANUAL', 'x')");
            jdbc.update("INSERT INTO postings (transaction_id, account_id, currency, direction, amount) VALUES"
                    + " ('ltx_bad', ?, 'USD', 'DEBIT', 100), ('ltx_bad', ?, 'USD', 'CREDIT', 99)", cash, fees);
        })).hasStackTraceContaining("does not balance in USD: debits 100, credits 99");
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> {
            jdbc.update("INSERT INTO ledger_transactions (id, type, description) VALUES ('ltx_one', 'MANUAL', 'x')");
            jdbc.update("INSERT INTO postings (transaction_id, account_id, currency, direction, amount) VALUES"
                    + " ('ltx_one', ?, 'USD', 'DEBIT', 100)", cash);
        })).hasStackTraceContaining("needs at least 2");

        assertThatThrownBy(() -> jdbc.update("UPDATE postings SET amount = amount + 1"))
                .hasStackTraceContaining("postings is append-only: UPDATE is not allowed");
        assertThatThrownBy(() -> jdbc.update("DELETE FROM postings"))
                .hasStackTraceContaining("postings is append-only: DELETE is not allowed");
        assertThatThrownBy(() -> jdbc.execute("TRUNCATE postings CASCADE"))
                .hasStackTraceContaining("append-only");
        assertThatThrownBy(() -> jdbc.update("DELETE FROM ledger_transactions"))
                .hasStackTraceContaining("append-only");
        assertThatThrownBy(() -> jdbc.update("UPDATE payment_events SET amount = 0"))
                .hasStackTraceContaining("append-only");
        assertThat(t.ledger.trialBalance().balanced()).isTrue();
        assertThat(t.store.transactionIdsForPayment(p.id())).hasSize(2);
    }

    @Test
    void theRegressionScenarioOnPostgresProducesTheSameGoldensAsInMemory() throws Exception {
        RegressionScenario s = new RegressionScenario(postgres());
        ReconciliationGoldenTest.checkReportsAndTrialBalance(s);
        // The cached balances equal the postings, computed independently in SQL.
        List<Map<String, Object>> drift = jdbc.queryForList("""
                SELECT b.account_id
                  FROM account_balances b
                  LEFT JOIN (SELECT account_id,
                                    sum(amount) FILTER (WHERE direction = 'DEBIT')  AS d,
                                    sum(amount) FILTER (WHERE direction = 'CREDIT') AS c
                               FROM postings GROUP BY account_id) p ON p.account_id = b.account_id
                 WHERE b.debit_total <> coalesce(p.d, 0) OR b.credit_total <> coalesce(p.c, 0)""");
        assertThat(drift).isEmpty();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM reconciliations", Long.class)).isEqualTo(2L);
    }

    @Test
    void merchantStatementsOnPostgresMatchTheGoldenAndADuplicateEventIsIgnored() throws Exception {
        RegressionScenario s = new RegressionScenario(postgres());
        ReconciliationGoldenTest.checkStatements(s);
        long processed = s.t.statements.processedCount("golden");
        // Delivering every event a second time (an at-least-once redelivery) changes nothing.
        new dev.akdubey.ledger.outbox.LocalEventPublisher(s.t.codec, s.t.statements, "golden").publish(s.t.outbox());
        assertThat(s.t.statements.processedCount("golden")).isEqualTo(processed);
        ReconciliationGoldenTest.compareStatements(s);
    }

    @Test
    void twentyConcurrentIdenticalRequestsCreateOnePaymentOnPostgres() throws Exception {
        TestLedger t = new TestLedger(11L, postgres());
        t.payments.createMerchant("cobalt-cycles", "Cobalt Cycles", 250, 25L);
        int n = 20;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<String>> results = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            results.add(pool.submit(() -> {
                start.await();
                try {
                    var o = t.idempotency.execute(new IdempotencyService.Request("cobalt-cycles", "burst", "POST",
                            "/v1/payments", RequestHasher.hashJson("{\"amount\":5000}")), () -> {
                        pause();
                        Payment p = t.payments.create(t.payment("cobalt-cycles", 5_000, "EUR", "burst", false));
                        return new IdempotencyService.Result(201, Map.of("id", p.id()));
                    });
                    return o.replayed() ? "replay" : "fresh";
                } catch (LedgerException e) {
                    return e.code().code();
                }
            }));
        }
        start.countDown();
        List<String> outcomes = new ArrayList<>();
        for (Future<String> f : results) {
            outcomes.add(f.get());
        }
        pool.shutdown();
        assertThat(outcomes).filteredOn("fresh"::equals).hasSize(1);
        assertThat(outcomes).filteredOn(o -> o.equals("replay") || o.equals("request_in_progress")).hasSize(n - 1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payments", Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT state FROM payments", String.class))
                .isEqualTo(PaymentState.AUTHORIZED.name());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM ledger_transactions", Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM idempotency_keys WHERE status = 'COMPLETED'",
                Long.class)).isEqualTo(1L);
    }

    private static void pause() {
        try {
            Thread.sleep(50); // keep the first request in flight while the others arrive
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void aStaleKeyIsTakenOverAndTheCrashedRequestIsFenced() {
        TestLedger t = new TestLedger(12L, postgres());
        t.payments.createMerchant("juniper-tea", "Juniper Tea House", 199, 0L);
        String hash = RequestHasher.hashJson("{}");
        t.idempotencyStore.begin("juniper-tea", "crashed", "POST", "/v1/payments", hash, t.clock.instant(),
                Duration.ofHours(24), Duration.ofSeconds(30), "dead-token");
        IdempotencyService.Request req = new IdempotencyService.Request("juniper-tea", "crashed", "POST",
                "/v1/payments", hash);
        assertThatThrownBy(() -> t.idempotency.execute(req, () -> null))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.REQUEST_IN_PROGRESS);

        t.clock.advance(Duration.ofSeconds(31));
        var outcome = t.idempotency.execute(req, () -> {
            Payment p = t.payments.create(t.payment("juniper-tea", 700, "GBP", "c1", false));
            return new IdempotencyService.Result(201, Map.of("id", p.id()));
        });
        assertThat(outcome.replayed()).isFalse();
        assertThat(t.metrics.count("ledger.idempotency.takeovers", "kind", "stale_lock")).isEqualTo(1.0);
        assertThat(t.idempotencyStore.complete("juniper-tea", "crashed", "dead-token",
                new StoredResponse(201, "{}"), t.clock.instant())).isFalse();
        var replay = t.idempotency.execute(req, () -> {
            throw new AssertionError("must not run again");
        });
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.response().body()).isEqualTo(outcome.response().body());
        assertThat(replay.response().body()).contains("pay_");
    }
}
