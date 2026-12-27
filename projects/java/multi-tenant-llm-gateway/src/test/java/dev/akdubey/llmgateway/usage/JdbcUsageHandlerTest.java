package dev.akdubey.llmgateway.usage;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DeadlockLoserDataAccessException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

/** The direct Postgres sink waits for a database that is away and does not wait for an event it refuses.
 *
 * @author Animesh Kumar Dubey
 */
class JdbcUsageHandlerTest {

    /** Fails with the exception for each attempt, until that is null. */
    private static final class FlakyRecorder extends UsageRecorder {
        final IntFunction<RuntimeException> failure;
        final List<String> recorded = new ArrayList<>();
        int attempts;

        FlakyRecorder(IntFunction<RuntimeException> failure) {
            super(null, null);
            this.failure = failure;
        }

        @Override
        public Outcome record(UsageEvent e) {
            RuntimeException ex = failure.apply(++attempts);
            if (ex != null) {
                throw ex;
            }
            recorded.add(e.requestId());
            return Outcome.RECORDED;
        }
    }

    private static AsyncUsageDispatcher run(FlakyRecorder recorder, Duration shutdown) {
        AsyncUsageDispatcher dispatcher = new AsyncUsageDispatcher(new JdbcUsageHandler(recorder), 10, shutdown);
        dispatcher.start();
        dispatcher.accept(AsyncUsageDispatcherTest.event("req_1"));
        dispatcher.accept(AsyncUsageDispatcherTest.event("req_2"));
        dispatcher.stop();
        return dispatcher;
    }

    @Test
    void eventsWaitForTheDatabaseToComeBack() {
        FlakyRecorder recorder = new FlakyRecorder(n -> switch (n) {
            case 1 -> new CannotCreateTransactionException("no connection");
            case 2 -> new DataAccessResourceFailureException("restarting");
            default -> null;
        });
        AsyncUsageDispatcher dispatcher = run(recorder, Duration.ofSeconds(10));

        assertThat(recorder.recorded).containsExactly("req_1", "req_2");
        assertThat(dispatcher.stats()).containsEntry("handled", 2L).containsEntry("failed", 0L);
    }

    @Test
    void refusedEventIsCountedOnceAndTheNextOneIsWritten() {
        FlakyRecorder recorder = new FlakyRecorder(n -> n == 1 ? new DataIntegrityViolationException("no tenant") : null);
        AsyncUsageDispatcher dispatcher = run(recorder, Duration.ofSeconds(10));

        assertThat(recorder.recorded).containsExactly("req_2");
        assertThat(dispatcher.stats()).containsEntry("handled", 1L).containsEntry("failed", 1L);
    }

    @Test
    void shutdownDoesNotWaitForeverForADatabaseThatStaysAway() throws Exception {
        FlakyRecorder recorder = new FlakyRecorder(n -> new DataAccessResourceFailureException("down"));
        long start = System.nanoTime();
        AsyncUsageDispatcher dispatcher = run(recorder, Duration.ofMillis(300));
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        for (int i = 0; i < 50 && (long) dispatcher.stats().get("failed") == 0; i++) {
            Thread.sleep(20);
        }
        assertThat(dispatcher.stats()).containsEntry("handled", 0L).containsEntry("failed", 1L)
                .containsEntry("queueDepth", 1);
    }

    @Test
    void outagesAreToldFromErrorsThatStay() {
        assertThat(DatabaseOutage.is(new DeadlockLoserDataAccessException("deadlock", null))).isTrue();
        assertThat(DatabaseOutage.is(new RuntimeException("listener failed",
                new CannotCreateTransactionException("no connection")))).isTrue();
        assertThat(DatabaseOutage.is(new UncategorizedSQLException("insert", null,
                new SQLException("cannot execute INSERT in a read-only transaction", "25006")))).isTrue();
        assertThat(DatabaseOutage.is(new TransactionSystemException("JDBC rollback failed"))).isTrue();
        assertThat(DatabaseOutage.is(new DataIntegrityViolationException("foreign key"))).isFalse();
        assertThat(DatabaseOutage.is(new DataAccessResourceFailureException("index row size exceeds maximum",
                new SQLException("index row size exceeds maximum", "54000")))).isFalse();
        assertThat(DatabaseOutage.is(new UncategorizedSQLException("insert", null, new SQLException("other"))))
                .isFalse();
    }
}
