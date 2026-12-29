package dev.akdubey.ledger.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.idempotency.IdempotencyCache;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.JdbcIdempotencyStore;
import dev.akdubey.ledger.idempotency.RequestHasher;
import dev.akdubey.ledger.idempotency.StoredResponse;
import dev.akdubey.ledger.ledger.AccountIds;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.outbox.OutboxMessage;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentState;
import dev.akdubey.ledger.regression.ReconciliationGoldenTest;
import dev.akdubey.ledger.regression.RegressionScenario;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.statements.JdbcStatementProjection;
import dev.akdubey.ledger.store.JdbcLedgerStore;
import dev.akdubey.ledger.store.SpringTransactor;
import dev.akdubey.ledger.support.MutableClock;
import dev.akdubey.ledger.support.TestLedger;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The ledger on a real Postgres (DATABASE_URL), driven without Spring: migrations and system account ids, the
 * database triggers that keep the journal balanced and append-only (and are added under load), the full regression scenario producing the
 * same goldens as the in-memory store, lock order under concurrent captures and settlement files, and idempotency
 * keys under concurrency, in a long request and after a crash. Every test gets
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
        return postgres("latest");
    }

    /** The same with the migrations up to {@code target} only. */
    private Function<MutableClock, TestLedger.Backend> postgres(String target) {
        String schema = "it_" + RUN + "_" + (++counter);
        ds = IntegrationSupport.dataSource(schema);
        opened.add(ds);
        schemas.add(schema);
        IntegrationSupport.migrate(ds, schema, target);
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
        Payment p = t.payments.create(t.payment("blue-heron-books", 10_000, "USD", "c1", true), Actor.LOCAL);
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
        assertThatThrownBy(() -> jdbc.execute("TRUNCATE payment_events"))
                .hasStackTraceContaining("payment_events is append-only: TRUNCATE is not allowed");
        assertThatThrownBy(() -> jdbc.update("INSERT INTO ledger_transactions (id, type) VALUES ('ltx_none',"
                + " 'MANUAL')")).hasStackTraceContaining("ltx_none has 0 posting(s), needs at least 2");
        assertThat(t.ledger.trialBalance().balanced()).isTrue();
        assertThat(t.store.transactionIdsForPayment(p.id())).hasSize(2);
    }

    /**
     * During a rolling update the old pods keep writing while the new one migrates. A capture writes the journal
     * first and payment_events second, a new payment the other way round: neither may deadlock with a migration.
     */
    @Test
    void theJournalGuardsAreAddedWhilePaymentsAreWritten() throws Exception {
        for (List<String> order : List.of(List.of("ledger_transactions", "payment_events"),
                List.of("payment_events", "ledger_transactions"))) {
            TestLedger t = new TestLedger(17L, postgres("3"));
            t.payments.createMerchant("cobalt-cycles", "Cobalt Cycles", 250, 25L);
            Payment p = new Payment("pay_old", "cobalt-cycles", 1_000, CurrencyCode.USD, PaymentState.CREATED, 0, 0, 0,
                    0, 0, null, null, null, null, 0, t.clock.instant(), t.clock.instant());
            t.store.insertPayment(p); // as the old version does, which knows nothing of the later columns
            HikariDataSource live = ds;
            String schema = schemas.getLast();
            CountDownLatch halfWritten = new CountDownLatch(1);
            together(List.of(() -> {
                halfWritten.await();
                IntegrationSupport.migrate(live, schema);
                return null;
            }, () -> {
                new TransactionTemplate(IntegrationSupport.txManager(live)).executeWithoutResult(s -> {
                    write(order.get(0), p);
                    halfWritten.countDown();
                    IntegrationSupport.await("the migration to wait for " + order.get(0), () -> jdbc.queryForObject(
                            "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = ?::regclass", Long.class,
                            schema + "." + order.get(0)) > 0);
                    write(order.get(1), p);
                });
                return null;
            }));
            assertThat(t.store.transactionIdsForPayment(p.id())).as("%s first", order.get(0)).hasSize(1);
            assertThat(t.store.paymentEvents(p.id())).as("a step from before the sign-in")
                    .allMatch(e -> e.actorName() == null).isNotEmpty();
            assertThatThrownBy(() -> jdbc.execute("TRUNCATE payment_events"))
                    .hasStackTraceContaining("payment_events is append-only");
            assertThatThrownBy(() -> jdbc.update("INSERT INTO ledger_transactions (id, type) VALUES ('ltx_none',"
                    + " 'MANUAL')")).hasStackTraceContaining("needs at least 2");
        }
    }

    /** What a capture writes into {@code table}, in plain SQL. */
    private void write(String table, Payment p) {
        if (table.equals("payment_events")) {
            jdbc.update("INSERT INTO payment_events (id, payment_id, seq, to_state, amount) VALUES"
                    + " (gen_random_uuid(), ?, 99, 'CAPTURED', 1000)", p.id());
            return;
        }
        jdbc.update("INSERT INTO ledger_transactions (id, type, payment_id) VALUES ('ltx_live', 'CAPTURE', ?)", p.id());
        jdbc.update("INSERT INTO postings (transaction_id, account_id, currency, direction, amount) VALUES"
                        + " ('ltx_live', ?, 'USD', 'DEBIT', 1000), ('ltx_live', ?, 'USD', 'CREDIT', 1000)",
                AccountIds.of(AccountIds.CASH_CLEARING, CurrencyCode.USD),
                AccountIds.of(AccountIds.REVENUE_FEES, CurrencyCode.USD));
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
                        Payment p = t.payments.create(t.payment("cobalt-cycles", 5_000, "EUR", "burst", false), Actor.LOCAL);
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
            Payment p = t.payments.create(t.payment("juniper-tea", 700, "GBP", "c1", false), Actor.LOCAL);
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

    private static final String CSV = "processor_ref,payment_id,amount,currency,status,settled_at\n";

    private static String row(Payment p) {
        return p.processorRef() + "," + p.id() + "," + p.capturedAmount() + "," + p.currency()
                + ",SETTLED,2026-12-02\n";
    }

    /** Runs the calls at the same moment, one thread each, and rethrows the first failure. */
    private static <T> List<T> together(List<Callable<T>> calls) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(calls.size());
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<T>> futures = calls.stream().map(c -> pool.submit(() -> {
                start.await();
                return c.call();
            })).toList();
            start.countDown();
            List<T> results = new ArrayList<>();
            for (Future<T> f : futures) {
                results.add(f.get());
            }
            return results;
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void aPaymentCapturedAtOnceNeverDeadlocksWithACapture() throws Exception {
        TestLedger t = new TestLedger(13L, postgres());
        t.payments.createMerchant("cobalt-cycles", "Cobalt Cycles", 250, 25L);
        // In INR and GBP cash:clearing sorts before the accounts of the authorization, in the other two it does not.
        for (int i = 0; i < 200; i++) {
            String currency = i % 2 == 0 ? "GBP" : "INR";
            Payment open = t.payments.create(t.payment("cobalt-cycles", 1_000, currency, "c", false), Actor.LOCAL);
            together(List.of(() -> t.payments.create(t.payment("cobalt-cycles", 1_000, currency, "c", true), Actor.LOCAL),
                    () -> t.payments.capture(open.id(), null, Actor.LOCAL)));
        }
        assertThat(t.payments.countsByState()).containsEntry(PaymentState.CAPTURED, 400L);
        assertThat(t.ledger.verifyBalances()).isEmpty();
    }

    @Test
    void settlementFilesThatNameTheCurrenciesInAnotherOrderDoNotDeadlock() throws Exception {
        TestLedger t = new TestLedger(14L, postgres());
        t.payments.createMerchant("cobalt-cycles", "Cobalt Cycles", 250, 25L);
        for (int i = 0; i < 25; i++) {
            List<Callable<Integer>> files = new ArrayList<>();
            for (List<String> order : List.of(List.of("USD", "EUR"), List.of("EUR", "USD"))) {
                StringBuilder csv = new StringBuilder(CSV);
                order.forEach(c -> csv.append(row(t.payments.create(t.payment("cobalt-cycles", 700, c, "c", true), Actor.LOCAL))));
                byte[] file = csv.toString().getBytes(StandardCharsets.UTF_8);
                files.add(() -> t.reconciliation.reconcile(file, "f.csv", Actor.LOCAL).report().summary().get("matched"));
            }
            assertThat(together(files)).containsExactly(2, 2);
        }
        assertThat(t.ledger.verifyBalances()).isEmpty();
    }

    @Test
    void oneFileUploadedManyTimesAtOnceSettlesOnceAndEveryUploadGetsTheReport() throws Exception {
        TestLedger t = new TestLedger(15L, postgres());
        t.payments.createMerchant("cobalt-cycles", "Cobalt Cycles", 250, 25L);
        StringBuilder csv = new StringBuilder(CSV);
        for (int i = 0; i < 20; i++) {
            csv.append(row(t.payments.create(t.payment("cobalt-cycles", 900, "EUR", "c", true), Actor.LOCAL)));
        }
        byte[] file = csv.toString().getBytes(StandardCharsets.UTF_8);
        List<Callable<String>> uploads = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String key = "upload-" + i;
            uploads.add(() -> {
                var o = t.idempotency.execute(new IdempotencyService.Request("_platform", key, "POST",
                        "/v1/reconciliations", RequestHasher.hashBytes(file)), () -> {
                    var run = t.reconciliation.reconcile(file, "same.csv", Actor.LOCAL);
                    return new IdempotencyService.Result(run.rerun() ? 200 : 201, Map.of("id", run.report().id()));
                });
                return o.response().status() + " " + o.response().body();
            });
        }
        List<String> answers = together(uploads);
        assertThat(answers).filteredOn(a -> a.startsWith("201")).hasSize(1);
        assertThat(answers).extracting(a -> a.substring(4)).containsOnly(answers.get(0).substring(4));
        assertThat(t.payments.countsByState()).containsOnly(Map.entry(PaymentState.SETTLED, 20L));
        assertThat(t.reconciliation.recent(10)).singleElement()
                .satisfies(r -> assertThat(r.reportJson()).isNull());
    }

    @Test
    void aRunningRequestKeepsItsKeyPastTheLockTimeout() throws Exception {
        TestLedger t = new TestLedger(16L, postgres());
        t.payments.createMerchant("juniper-tea", "Juniper Tea House", 199, 0L);
        IdempotencyService service = new IdempotencyService(t.idempotencyStore, IdempotencyCache.NONE, t.tx,
                Clock.systemUTC(), Duration.ofHours(24), Duration.ofSeconds(1), t.mapper, t.metrics);
        IdempotencyService.Request req = new IdempotencyService.Request("juniper-tea", "slow", "POST",
                "/v1/payments", RequestHasher.hashJson("{}"));
        CountDownLatch retried = new CountDownLatch(1);
        List<String> answers = together(List.of(() -> service.execute(req, () -> {
            try {
                retried.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return new IdempotencyService.Result(201, Map.of("id", t.payments.create(
                    t.payment("juniper-tea", 700, "GBP", "c1", false), Actor.LOCAL).id()));
        }).response().body(), () -> {
            Thread.sleep(2_500); // two and a half lock timeouts
            try {
                return service.execute(req, () -> new IdempotencyService.Result(201, Map.of())).response().body();
            } catch (LedgerException e) {
                return e.code().code();
            } finally {
                retried.countDown();
            }
        }));
        assertThat(answers.get(0)).contains("pay_");
        assertThat(answers.get(1)).isEqualTo("request_in_progress");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payments", Long.class)).isEqualTo(1L);
    }
}
