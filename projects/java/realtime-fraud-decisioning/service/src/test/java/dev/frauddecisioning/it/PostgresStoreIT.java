package dev.frauddecisioning.it;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.rules;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.zaxxer.hikari.HikariDataSource;
import dev.frauddecisioning.TestData;
import dev.frauddecisioning.config.PlatformEnvironmentPostProcessor;
import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.DecisionService;
import dev.frauddecisioning.decision.ScoreOutcome;
import dev.frauddecisioning.decision.ScoreResponse;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.decision.TransactionConflictException;
import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.events.ReplayService;
import dev.frauddecisioning.features.FeatureSnapshot;
import dev.frauddecisioning.features.InMemoryFeatureStore;
import dev.frauddecisioning.features.RedisFeatureStore;
import dev.frauddecisioning.idempotency.IdempotencyGuard;
import dev.frauddecisioning.idempotency.RedisIdempotencyGuard;
import dev.frauddecisioning.messaging.CaseNotification;
import dev.frauddecisioning.messaging.CaseNotifications;
import dev.frauddecisioning.messaging.DecisionEventMessage;
import dev.frauddecisioning.messaging.JdbcCaseNotifications;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.messaging.MessagingMetrics;
import dev.frauddecisioning.messaging.ReviewResolutionListener;
import dev.frauddecisioning.messaging.ReviewResolutionMessage;
import dev.frauddecisioning.model.ModelResult;
import dev.frauddecisioning.model.ModelScorer;
import dev.frauddecisioning.outbox.OutboxMessage;
import dev.frauddecisioning.outbox.OutboxPublisher;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import dev.frauddecisioning.store.JdbcDecisionStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.transaction.support.DefaultTransactionStatus;

/**
 * The Postgres store against a real database (DATABASE_URL), in its own schema it_<run> migrated by Flyway.
 * Tests that also need Redis are enabled by REDIS_URL as well.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresStoreIT {

    private final String run = IntegrationSupport.runId();
    private final String schema = "it_" + run;
    private final MessageCodec codec = new MessageCodec();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private HikariDataSource ds;
    private JdbcTemplate sql;
    private JdbcDecisionStore store;

    /** Counts model calls across all service instances of a test. */
    static final class CountingScorer implements ModelScorer {
        final AtomicInteger calls = new AtomicInteger();
        final double score;

        CountingScorer(double score) {
            this.score = score;
        }

        @Override
        public ModelResult score(Map<String, Double> features) {
            calls.incrementAndGet();
            return new ModelResult(score, List.of("NEW_DEVICE"));
        }

        @Override
        public String modelVersion() {
            return "it-model";
        }
    }

    @BeforeAll
    void migrate() {
        ds = IntegrationSupport.dataSource(schema);
        IntegrationSupport.migrate(ds, schema);
        sql = new JdbcTemplate(ds);
        store = new JdbcDecisionStore(ds, new DataSourceTransactionManager(ds), codec, Clock.systemUTC());
    }

    @BeforeEach
    void truncate() {
        sql.execute("TRUNCATE decisions, review_cases, outbox, processed_events, case_notifications");
    }

    @AfterAll
    void dropSchema() {
        executor.shutdownNow();
        IntegrationSupport.dropSchema(ds, schema);
        ds.close();
    }

    private long count(String query, Object... args) {
        return sql.queryForObject(query, Long.class, args);
    }

    private DecisionService service(ModelScorer scorer, IdempotencyGuard guard,
                                    dev.frauddecisioning.features.FeatureStore features) {
        return new DecisionService(features, scorer, new RulesEngine(rules(), 0.30, 0.80), store, guard,
                new DecisionStats(100), executor, Duration.ofMillis(500), Duration.ofSeconds(2));
    }

    @Test
    void flywayCreatedTheSchemaWithItsConstraintsAndIndexes() {
        assertThat(sql.queryForList("SELECT version FROM flyway_schema_history WHERE success AND version IS NOT NULL "
                + "ORDER BY installed_rank", String.class)).containsExactly("1", "2", "3", "4");
        assertThat(sql.queryForList("SELECT indexname FROM pg_indexes WHERE schemaname = ?", String.class, schema))
                .contains("review_cases_pending_idx", "outbox_unpublished_idx", "decisions_account_time_idx",
                        "case_notifications_open_idx", "review_cases_resolved_idx");

        service(new CountingScorer(0.55), IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(tx("tx-r", "acct-1", "899.00", T0));
        for (Map.Entry<String, String> refused : Map.of(
                "UPDATE review_cases SET status = 'RESOLVED', resolved_at = now()", "review_cases_check",
                "UPDATE review_cases SET note = repeat('x', 601)", "review_cases_note_check",
                "UPDATE decisions SET score = 1.5", "decisions_score_check",
                "UPDATE decisions SET amount = 0", "decisions_amount_check",
                "UPDATE decisions SET decision = 'MAYBE'", "decisions_decision_check").entrySet()) {
            assertThatThrownBy(() -> sql.update(refused.getKey())).hasMessageContaining(refused.getValue());
        }
    }

    @Test
    void theSameIdWithOtherDetailsIsAConflictOnEveryPath() {
        // Nanoseconds are more than Postgres keeps; the same request must still count as the same.
        Transaction first = tx("tx-1", "acct-1", "1.00", T0.plusNanos(123_456_789));
        ScoreResponse stored = service(new CountingScorer(0.05), IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(first).response();
        Transaction other = tx("tx-1", "acct-1", "9000.00", T0.plusNanos(123_456_789));

        assertThat(store.findDecision(first)).contains(stored);
        assertThat(store.recordDecision(first, stored)).contains(stored);
        assertThatThrownBy(() -> store.findDecision(other)).isInstanceOf(TransactionConflictException.class);
        assertThatThrownBy(() -> store.recordDecision(other, stored)).isInstanceOf(TransactionConflictException.class);
        assertThatThrownBy(() -> service(new CountingScorer(0.05), IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(other)).isInstanceOf(TransactionConflictException.class);
    }

    @Test
    void theRelayNeverSeesALaterEventOfAnAccountBeforeAnEarlierOne() throws Exception {
        // One decision of acct-1 is held open just before its commit; the next one of acct-1 must wait for it, a
        // decision of another account must not.
        CountDownLatch inserted = new CountDownLatch(1);
        CountDownLatch commit = new CountDownLatch(1);
        DataSourceTransactionManager slowCommit = new DataSourceTransactionManager(ds) {
            @Override
            protected void doCommit(DefaultTransactionStatus status) {
                inserted.countDown();
                try {
                    commit.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                super.doCommit(status);
            }
        };
        ScoreResponse response = new ScoreResponse("x", Decision.APPROVE, 0.05, List.of(), "it-model", 1.0, false);
        JdbcDecisionStore slow = new JdbcDecisionStore(ds, slowCommit, codec, Clock.systemUTC());
        Future<?> first = executor.submit(() -> slow.recordDecision(tx("tx-1", "acct-1", "1.00", T0), response));
        inserted.await();
        Future<?> second = executor.submit(() -> store.recordDecision(tx("tx-2", "acct-1", "1.00", T0), response));
        store.recordDecision(tx("tx-3", "acct-2", "1.00", T0), response);
        Thread.sleep(300);
        List<String> published = new ArrayList<>();
        OutboxPublisher publisher = batch -> {
            batch.forEach(m -> published.add(m.transactionId()));
            return OutboxPublisher.Result.all(batch);
        };

        try {
            store.relayBatch(10, publisher);
            assertThat(published).containsExactly("tx-3");
        } finally {
            commit.countDown();
        }
        first.get();
        second.get();
        store.relayBatch(10, publisher);

        assertThat(published).containsExactly("tx-3", "tx-1", "tx-2");
    }

    @Test
    void aVerdictWithTheLongestNoteAndAnalystIsApplied() {
        service(new CountingScorer(0.55), IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(tx("tx-r", "acct-1", "899.00", T0));
        ReviewResolutionListener listener = new ReviewResolutionListener(codec, store,
                new MessagingMetrics(new SimpleMeterRegistry()));
        Acknowledgment ack = mock(Acknowledgment.class);
        String verdict = codec.encodeResolution(new ReviewResolutionMessage(1, "res-1", "tx-r", "APPROVE",
                "n".repeat(500), "a".repeat(64)));

        listener.onMessage(new ConsumerRecord<>("fraud.review-resolutions", 0, 0, "tx-r", verdict), ack);

        assertThat(store.findReview("tx-r")).get().satisfies(c -> {
            assertThat(c.outcome()).isEqualTo(Decision.APPROVE);
            assertThat(c.note()).hasSize(567);
        });
        verify(ack).acknowledge();
    }

    @Test
    void longListsKeepTheNewestResolvedAndClosedCases() {
        sql.update("INSERT INTO decisions (transaction_id, account_id, amount, currency, merchant_category, country, "
                + "device_id, event_time, decision, score, fallback_used, model_version, latency_ms, decided_at) "
                + "SELECT 'tx-' || i, 'acct-1', 1, 'USD', 'fuel', 'US', 'd', now(), 'REVIEW', 0.5, false, 'm', 1, now() "
                + "FROM generate_series(1001, 2001) i");
        sql.update("INSERT INTO review_cases (transaction_id, account_id, amount, currency, score, created_at, status, "
                + "outcome, resolved_at) SELECT 'tx-' || i, 'acct-1', 1, 'USD', 0.5, now() + i * interval '1 s', "
                + "'RESOLVED', 'APPROVE', now() + i * interval '1 s' FROM generate_series(1001, 2001) i");
        sql.update("INSERT INTO case_notifications (transaction_id, account_id, status, opened_at, outcome, closed_at) "
                + "SELECT 'tx-' || i, 'acct-1', 'CLOSED', now() + i * interval '1 s', 'APPROVE', "
                + "now() + i * interval '1 s' FROM generate_series(1001, 2001) i");
        CaseNotifications cases = new JdbcCaseNotifications(ds, new DataSourceTransactionManager(ds));

        assertThat(store.reviews(Optional.of(ReviewCase.Status.RESOLVED))).hasSize(1000)
                .first().extracting(ReviewCase::id).isEqualTo("tx-2001");
        assertThat(store.reviews(Optional.empty())).first().extracting(ReviewCase::id).isEqualTo("tx-2001");
        assertThat(cases.list(Optional.empty())).hasSize(1000)
                .first().extracting(CaseNotification::transactionId).isEqualTo("tx-2001");
        assertThat(cases.list(Optional.of(CaseNotification.Status.CLOSED)))
                .first().extracting(CaseNotification::transactionId).isEqualTo("tx-2001");
        assertThat(cases.list(Optional.of(CaseNotification.Status.OPEN))).isEmpty();
    }

    @Test
    void scoringWritesTheDecisionItsReviewCaseAndItsOutboxEventTogether() {
        DecisionService service = service(new CountingScorer(0.55), IdempotencyGuard.NONE, new InMemoryFeatureStore());

        ScoreResponse response = service.score(tx("tx-r", "acct-1", "899.00", T0)).response();

        assertThat(response.decision()).isEqualTo(Decision.REVIEW);
        assertThat(count("SELECT count(*) FROM decisions WHERE transaction_id = 'tx-r'")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM review_cases WHERE transaction_id = 'tx-r' AND status = 'PENDING'"))
                .isEqualTo(1);
        Map<String, Object> outbox = sql.queryForMap(
                "SELECT event_type, partition_key, payload::text AS payload, published_at FROM outbox");
        assertThat(outbox).containsEntry("event_type", "DECISION").containsEntry("partition_key", "acct-1");
        assertThat(outbox.get("published_at")).isNull();
        DecisionEventMessage message = codec.decodeDecisionEvent((String) outbox.get("payload"));
        assertThat(message.transactionId()).isEqualTo("tx-r");
        assertThat(message.transaction().amount()).isEqualTo("899.00");
        assertThat(store.findDecision(tx("tx-r", "acct-1", "899.00", T0))).contains(response);
        assertThat(store.pendingReviews()).isEqualTo(1);
    }

    @Test
    void aFailedOutboxInsertRollsTheDecisionBack() {
        // Occupy the event id the decision's outbox row will need, so its insert violates the unique constraint.
        sql.update("INSERT INTO outbox (event_id, event_type, transaction_id, partition_key, payload) "
                        + "VALUES (?, 'DECISION', 'tx-x', 'acct-1', '{}'::jsonb)",
                MessageCodec.eventId(DecisionEvent.Type.DECISION, "tx-x"));
        DecisionService service = service(new CountingScorer(0.55), IdempotencyGuard.NONE, new InMemoryFeatureStore());

        assertThatThrownBy(() -> service.score(tx("tx-x", "acct-1", "899.00", T0)))
                .hasMessageContaining("outbox_event_id_key");

        assertThat(count("SELECT count(*) FROM decisions")).isZero();
        assertThat(count("SELECT count(*) FROM review_cases")).isZero();
        assertThat(count("SELECT count(*) FROM outbox")).isEqualTo(1);
    }

    @Test
    void retriesOfTheSameTransactionIdAreServedFromPostgresEvenAfterARestart() {
        CountingScorer scorer = new CountingScorer(0.05);
        ScoreOutcome first = service(scorer, IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(tx("tx-1", "acct-1", "20.00", T0));
        // A new service instance has an empty in-process map, like a restarted pod.
        ScoreOutcome retry = service(scorer, IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(tx("tx-1", "acct-1", "20.00", T0));

        assertThat(first.idempotentReplay()).isFalse();
        assertThat(retry.idempotentReplay()).isTrue();
        assertThat(retry.response()).isEqualTo(first.response());
        assertThat(scorer.calls).hasValue(1);
        assertThat(count("SELECT count(*) FROM outbox")).isEqualTo(1);
        // The direct insert path also reports the stored row when the primary key is taken.
        assertThat(store.recordDecision(tx("tx-1", "acct-1", "20.00", T0), first.response())).contains(first.response());
    }

    @Test
    void concurrentRequestsOnTwoReplicasStoreOneDecision() throws Exception {
        CountingScorer scorer = new CountingScorer(0.05);
        List<DecisionService> replicas = List.of(
                service(scorer, IdempotencyGuard.NONE, new InMemoryFeatureStore()),
                service(scorer, IdempotencyGuard.NONE, new InMemoryFeatureStore()));
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ScoreOutcome>> results = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            for (int i = 0; i < 16; i++) {
                DecisionService replica = replicas.get(i % 2);
                results.add(pool.submit(() -> {
                    start.await();
                    return replica.score(tx("tx-race", "acct-1", "20.00", T0));
                }));
            }
            start.countDown();
            Set<ScoreResponse> responses = ConcurrentHashMap.newKeySet();
            for (Future<ScoreOutcome> f : results) {
                responses.add(f.get().response());
            }
            assertThat(responses).hasSize(1);
        }
        assertThat(count("SELECT count(*) FROM decisions WHERE transaction_id = 'tx-race'")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM outbox WHERE transaction_id = 'tx-race'")).isEqualTo(1);
    }

    @Test
    void resolvingAReviewWritesItsEventInTheSameTransaction() {
        service(new CountingScorer(0.55), IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(tx("tx-r", "acct-1", "899.00", T0));

        ReviewCase resolved = store.resolveReview("tx-r", Decision.DECLINE, "cardholder confirmed fraud",
                TestData.REVIEWER);

        assertThat(resolved.status()).isEqualTo(ReviewCase.Status.RESOLVED);
        assertThat(resolved.note()).isEqualTo("cardholder confirmed fraud");
        assertThat(resolved.resolvedBy()).isEqualTo("anna");
        assertThat(sql.queryForObject("SELECT reviewer_id FROM review_cases WHERE transaction_id = 'tx-r'", String.class))
                .isEqualTo("id-of-anna");
        assertThat(store.reviews(Optional.of(ReviewCase.Status.RESOLVED))).extracting(ReviewCase::id)
                .containsExactly("tx-r");
        assertThat(sql.queryForList("SELECT event_type FROM outbox ORDER BY id", String.class))
                .containsExactly("DECISION", "REVIEW_RESOLVED");
        assertThat(store.recentEvents(10)).extracting(DecisionEvent::type)
                .containsExactly(DecisionEvent.Type.DECISION, DecisionEvent.Type.REVIEW_RESOLVED);
        assertThatThrownBy(() -> store.resolveReview("tx-r", Decision.APPROVE, null, TestData.REVIEWER))
                .isInstanceOf(ReviewQueue.AlreadyResolvedException.class);
        assertThatThrownBy(() -> store.resolveReview("nope", Decision.APPROVE, null, TestData.REVIEWER))
                .isInstanceOf(ReviewQueue.NotFoundException.class);
        assertThat(count("SELECT count(*) FROM outbox")).isEqualTo(2);
    }

    @Test
    void theRelayMarksConfirmedRowsAndKeepsTheRestAfterAFailure() {
        DecisionService service = service(new CountingScorer(0.05), IdempotencyGuard.NONE, new InMemoryFeatureStore());
        for (int i = 1; i <= 4; i++) {
            service.score(tx("tx-" + i, "acct-" + (i % 2), "20.00", T0.plusSeconds(i)));
        }
        List<OutboxMessage> sent = new ArrayList<>();
        OutboxPublisher failOnThird = batch -> {
            List<Long> ok = new ArrayList<>();
            for (OutboxMessage m : batch) {
                if (m.transactionId().equals("tx-3")) {
                    return new OutboxPublisher.Result(ok, m.id(), "broker unavailable");
                }
                sent.add(m);
                ok.add(m.id());
            }
            return new OutboxPublisher.Result(ok, null, null);
        };

        assertThat(store.relayBatch(10, failOnThird)).isEqualTo(2);
        assertThat(store.pendingCount()).isEqualTo(2);
        assertThat(sql.queryForObject("SELECT last_error FROM outbox WHERE transaction_id = 'tx-3'", String.class))
                .isEqualTo("broker unavailable");

        assertThat(store.relayBatch(10, OutboxPublisher.Result::all)).isEqualTo(2);
        assertThat(store.pendingCount()).isZero();
        assertThat(sent).extracting(OutboxMessage::key).containsExactly("acct-1", "acct-0");
        assertThat(store.purgePublished(Duration.ZERO.minusSeconds(1))).isEqualTo(4);
    }

    @Test
    void onlyOneRelayPublishesAtATime() throws Exception {
        service(new CountingScorer(0.05), IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(tx("tx-1", "acct-1", "20.00", T0));
        CountDownLatch insidePublish = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Future<Integer> first = executor.submit(() -> store.relayBatch(10, batch -> {
            insidePublish.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return OutboxPublisher.Result.all(batch);
        }));
        insidePublish.await();

        int second = store.relayBatch(10, OutboxPublisher.Result::all);
        release.countDown();

        assertThat(second).as("the advisory lock is held by the first relay").isZero();
        assertThat(first.get()).isEqualTo(1);
    }

    @Test
    void replayRebuildsFeatureStateFromTheDecisionsTable() {
        InMemoryFeatureStore features = new InMemoryFeatureStore();
        DecisionService service = service(new CountingScorer(0.05), IdempotencyGuard.NONE, features);
        for (int i = 0; i < 5; i++) {
            service.score(tx("tx-" + i, "acct-1", "10.0" + i, "grocery", i < 3 ? "US" : "GB", "dev-" + (i % 2),
                    T0.plus(Duration.ofMinutes(15L * i))));
        }
        service.score(tx("tx-other", "acct-2", "99.00", T0));
        Transaction probe = tx("probe", "acct-1", "1.00", "grocery", "US", "dev-0", T0.plus(Duration.ofHours(1)));
        FeatureSnapshot before = features.snapshot(probe);

        ReplayService.ReplayResult result = new ReplayService(store, features).replay();

        assertThat(result.eventsReplayed()).isEqualTo(6);
        assertThat(result.accountsRebuilt()).isEqualTo(2);
        assertThat(features.snapshot(probe)).isEqualTo(before);
        assertThat(before.count1h()).isEqualTo(4);
    }

    @Test
    void theNotifierProjectionIgnoresRedeliveredEvents() {
        CaseNotifications cases = new JdbcCaseNotifications(ds, new DataSourceTransactionManager(ds));
        service(new CountingScorer(0.55), IdempotencyGuard.NONE, new InMemoryFeatureStore())
                .score(tx("tx-r", "acct-1", "899.00", T0));
        store.resolveReview("tx-r", Decision.APPROVE, "known traveller", TestData.REVIEWER);
        List<DecisionEventMessage> events = sql.queryForList("SELECT payload::text FROM outbox ORDER BY id",
                String.class).stream().map(codec::decodeDecisionEvent).toList();

        assertThat(cases.apply(events.get(0), "g")).isEqualTo(CaseNotifications.Result.APPLIED);
        assertThat(cases.apply(events.get(0), "g")).isEqualTo(CaseNotifications.Result.DUPLICATE);
        assertThat(cases.find("tx-r")).get().extracting(c -> c.status().name()).isEqualTo("OPEN");
        assertThat(cases.apply(events.get(1), "g")).isEqualTo(CaseNotifications.Result.APPLIED);
        assertThat(cases.apply(events.get(0), "other-group")).isEqualTo(CaseNotifications.Result.APPLIED);
        assertThat(cases.find("tx-r")).get().satisfies(c -> {
            assertThat(c.status().name()).isEqualTo("CLOSED");
            assertThat(c.outcome()).isEqualTo(Decision.APPROVE);
            assertThat(c.score()).isEqualTo(0.55);
        });
        assertThat(count("SELECT count(*) FROM processed_events")).isEqualTo(3);
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
    void withTheRedisGuardTwoReplicasStillStoreOneDecisionAndScoreOnce() throws Exception {
        LettuceConnectionFactory factory = IntegrationSupport.redisConnectionFactory(System.getenv("REDIS_URL"));
        StringRedisTemplate redis = new StringRedisTemplate(factory);
        String prefix = "fraud:it-" + run + ":";
        try {
            CountingScorer scorer = new CountingScorer(0.05);
            RedisFeatureStore features = new RedisFeatureStore(redis, prefix);
            List<DecisionService> replicas = List.of(
                    service(scorer, new RedisIdempotencyGuard(redis, prefix, Duration.ofMinutes(5), "replica-a"),
                            features),
                    service(scorer, new RedisIdempotencyGuard(redis, prefix, Duration.ofMinutes(5), "replica-b"),
                            features));
            CountDownLatch start = new CountDownLatch(1);
            List<Future<ScoreOutcome>> results = new ArrayList<>();
            try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
                for (int i = 0; i < 16; i++) {
                    DecisionService replica = replicas.get(i % 2);
                    results.add(pool.submit(() -> {
                        start.await();
                        return replica.score(tx("tx-redis", "acct-r", "20.00", T0));
                    }));
                }
                start.countDown();
                long fresh = 0;
                Set<ScoreResponse> responses = ConcurrentHashMap.newKeySet();
                for (Future<ScoreOutcome> f : results) {
                    responses.add(f.get().response());
                    fresh += f.get().idempotentReplay() ? 0 : 1;
                }
                assertThat(responses).hasSize(1);
                assertThat(fresh).isEqualTo(1);
            }
            assertThat(scorer.calls).hasValue(1);
            assertThat(count("SELECT count(*) FROM decisions WHERE transaction_id = 'tx-redis'")).isEqualTo(1);
            assertThat(redis.getExpire(prefix + "idem:tx-redis")).isPositive();
            assertThat(features.describe("acct-r")).get().extracting(v -> v.transactionsRetained()).isEqualTo(1);
        } finally {
            IntegrationSupport.deleteKeys(redis, prefix);
            factory.destroy();
        }
    }

    /**
     * The sslmode of DATABASE_URL reaches the server through the JDBC conversion: with sslmode=disable the
     * session is unencrypted; with sslmode=require it is encrypted when the server has TLS on, and refused when it
     * has not (as the CI service container and the local compose Postgres have).
     */
    @Test
    void sslmodeOfTheDatabaseUrlReachesTheServer() throws Exception {
        String base = System.getenv("DATABASE_URL").replaceAll("[?&]sslmode=[^&]*", "");
        String sep = base.contains("?") ? "&" : "?";

        Map<String, Object> disabled = PlatformEnvironmentPostProcessor.datasourceProperties(base + sep + "sslmode=disable");
        boolean serverHasTls;
        try (Connection c = connect(disabled); Statement s = c.createStatement()) {
            ResultSet rs = s.executeQuery("SELECT current_setting('ssl') = 'on', "
                    + "(SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid())");
            rs.next();
            serverHasTls = rs.getBoolean(1);
            assertThat(rs.getBoolean(2)).isFalse();
        }

        Map<String, Object> required = PlatformEnvironmentPostProcessor.datasourceProperties(base + sep + "sslmode=require");
        assertThat((String) required.get("spring.datasource.url")).endsWith("sslmode=require");
        if (serverHasTls) {
            try (Connection c = connect(required); Statement s = c.createStatement()) {
                ResultSet rs = s.executeQuery("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()");
                rs.next();
                assertThat(rs.getBoolean(1)).isTrue();
            }
        } else {
            assertThatThrownBy(() -> connect(required).close()).hasMessageContaining("does not support SSL");
        }
    }

    private static Connection connect(Map<String, Object> db) throws java.sql.SQLException {
        return DriverManager.getConnection((String) db.get("spring.datasource.url"),
                (String) db.get("spring.datasource.username"), (String) db.get("spring.datasource.password"));
    }
}
