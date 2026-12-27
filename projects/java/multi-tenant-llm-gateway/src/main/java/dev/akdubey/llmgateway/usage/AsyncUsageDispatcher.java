package dev.akdubey.llmgateway.usage;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Decouples the request path from the usage sink. {@link #accept} is a non-blocking
 * {@code offer} into a bounded queue; when the queue is full the event is dropped and counted,
 * so a slow or absent broker or database can never add latency to a request or exhaust memory.
 * A quarter of the slots is kept for billable events: refused requests are not rate limited, and a
 * flood of them must not push out the usage of served ones.
 * One background thread drains the queue into the {@link UsageEventHandler}.
 *
 * <p>Shutdown order: this lifecycle stops after the web server (lower phase), so no new events
 * arrive; it then drains the queue for up to {@code shutdownTimeout} and calls
 * {@link UsageEventHandler#flush()} before the Kafka producer or the DataSource are closed.
 *
 * @author Animesh Kumar Dubey
 */
public class AsyncUsageDispatcher implements UsageEventSink, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AsyncUsageDispatcher.class);

    private final UsageEventHandler handler;
    private final BlockingQueue<UsageEvent> queue;
    private final int billableOnlySlots;
    private final Duration shutdownTimeout;
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong handled = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private volatile Thread worker;
    private volatile boolean running;

    public AsyncUsageDispatcher(UsageEventHandler handler, int capacity, Duration shutdownTimeout) {
        this.handler = handler;
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.billableOnlySlots = (capacity + 3) / 4;
        this.shutdownTimeout = shutdownTimeout;
    }

    @Override
    public void accept(UsageEvent event) {
        boolean mayQueue = event.billable() || queue.remainingCapacity() > billableOnlySlots;
        if (mayQueue && queue.offer(event)) {
            accepted.incrementAndGet();
        } else if (dropped.incrementAndGet() % 1000 == 1) {
            log.warn("usage event buffer full ({} slots, {} of them for billable events only), dropping events; "
                    + "dropped so far: {}", queue.size() + queue.remainingCapacity(), billableOnlySlots, dropped.get());
        }
    }

    @Override
    public synchronized void start() {
        running = true;
        worker = Thread.ofPlatform().daemon().name("usage-" + handler.name()).start(this::drainLoop);
    }

    @Override
    public synchronized void stop() {
        running = false;
        Thread t = worker;
        if (t != null) {
            try {
                t.join(shutdownTimeout.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (t.isAlive()) {
                t.interrupt();
                log.warn("usage dispatcher stopped with {} events still buffered", queue.size());
            }
        }
        handler.flush();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** After the web server (which stops at DEFAULT_PHASE - 2048) has stopped taking requests. */
    @Override
    public int getPhase() {
        return SmartLifecycle.DEFAULT_PHASE - 4096;
    }

    private void drainLoop() {
        while (running || !queue.isEmpty()) {
            UsageEvent event;
            try {
                event = queue.poll(200, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                return;
            }
            if (event == null) {
                continue;
            }
            try {
                handler.handle(event);
                handled.incrementAndGet();
            } catch (InterruptedException e) {
                failed.incrementAndGet();
                log.warn("usage sink {} stopped before {} was written", handler.name(), event.requestId());
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                failed.incrementAndGet();
                log.warn("usage sink {} failed for {}: {}", handler.name(), event.requestId(), e.toString());
            }
        }
    }

    public Map<String, Object> stats() {
        return Map.of("sink", handler.name(), "accepted", accepted.get(), "dropped", dropped.get(),
                "handled", handled.get(), "failed", failed.get(), "queueDepth", queue.size());
    }
}
