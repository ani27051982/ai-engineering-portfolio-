package dev.akdubey.llmgateway.usage;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Tests for the async usage dispatcher: full-buffer drops, draining on stop and
 * handler failures.
 *
 * @author Animesh Kumar Dubey
 */
public class AsyncUsageDispatcherTest {

    public static UsageEvent event(String id) {
        return new UsageEvent(1, id, Instant.parse("2026-12-16T10:00:00Z"), "alpha", "POST", "/v1/chat", 200, 3,
                "fast", "echo", "echo-fast", false, true, 10, 12, 22, new BigDecimal("0.00002300"));
    }

    /** A handler that blocks until released, like a producer waiting for an absent broker. */
    static final class BlockingHandler implements UsageEventHandler {
        final CountDownLatch release = new CountDownLatch(1);
        final List<String> handled = new CopyOnWriteArrayList<>();
        volatile boolean flushed;

        @Override
        public void handle(UsageEvent event) throws Exception {
            release.await(5, TimeUnit.SECONDS);
            handled.add(event.requestId());
        }

        @Override
        public void flush() {
            flushed = true;
        }

        @Override
        public String name() {
            return "blocking";
        }
    }

    @Test
    void fullBufferDropsAndCountsWithoutBlockingTheCaller() {
        BlockingHandler handler = new BlockingHandler();
        AsyncUsageDispatcher dispatcher = new AsyncUsageDispatcher(handler, 2, Duration.ofSeconds(2));
        dispatcher.start();

        long start = System.nanoTime();
        for (int i = 0; i < 10; i++) {
            dispatcher.accept(event("req_" + i));
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        // One event may be in the handler already, two wait in the buffer, the rest are dropped.
        assertThat(elapsedMs).isLessThan(500);
        assertThat((long) dispatcher.stats().get("dropped")).isBetween(7L, 8L);
        handler.release.countDown();
        dispatcher.stop();
    }

    @Test
    void refusedRequestsCannotFillTheSlotsOfBillableEvents() {
        BlockingHandler handler = new BlockingHandler();
        AsyncUsageDispatcher dispatcher = new AsyncUsageDispatcher(handler, 8, Duration.ofSeconds(5));
        for (int i = 0; i < 20; i++) {
            dispatcher.accept(new UsageEvent(1, "refused_" + i, Instant.parse("2026-12-16T10:00:00Z"),
                    UsageEvent.UNAUTHENTICATED, "POST", "/v1/chat", 401, 1, null, null, null, false, false, 0, 0, 0,
                    BigDecimal.ZERO));
        }
        dispatcher.accept(event("paid_1"));
        dispatcher.accept(event("paid_2"));

        assertThat(dispatcher.stats()).containsEntry("accepted", 8L).containsEntry("dropped", 14L);
        handler.release.countDown();
        dispatcher.start();
        dispatcher.stop();
        assertThat(handler.handled).hasSize(8).contains("paid_1", "paid_2");
    }

    @Test
    void stopDrainsTheBufferAndFlushesTheHandler() {
        BlockingHandler handler = new BlockingHandler();
        handler.release.countDown();
        AsyncUsageDispatcher dispatcher = new AsyncUsageDispatcher(handler, 100, Duration.ofSeconds(5));
        dispatcher.start();
        for (int i = 0; i < 50; i++) {
            dispatcher.accept(event("req_" + i));
        }
        dispatcher.stop();

        assertThat(handler.handled).hasSize(50);
        assertThat(handler.flushed).isTrue();
        assertThat(dispatcher.stats()).containsEntry("handled", 50L).containsEntry("queueDepth", 0);
    }

    @Test
    void handlerFailuresAreCountedAndLaterEventsStillFlow() {
        List<String> handled = new CopyOnWriteArrayList<>();
        UsageEventHandler flaky = new UsageEventHandler() {
            @Override
            public void handle(UsageEvent event) {
                if (event.requestId().endsWith("bad")) {
                    throw new IllegalStateException("sink down");
                }
                handled.add(event.requestId());
            }

            @Override
            public String name() {
                return "flaky";
            }
        };
        AsyncUsageDispatcher dispatcher = new AsyncUsageDispatcher(flaky, 10, Duration.ofSeconds(5));
        dispatcher.start();
        dispatcher.accept(event("req_1"));
        dispatcher.accept(event("req_bad"));
        dispatcher.accept(event("req_2"));
        dispatcher.stop();

        assertThat(handled).containsExactly("req_1", "req_2");
        assertThat(dispatcher.stats()).containsEntry("failed", 1L).containsEntry("handled", 2L);
    }
}
