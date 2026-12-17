package dev.akdubey.llmobs.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends spans to a collector's {@code POST /v1/traces} in batches.
 *
 * <ul>
 *   <li>{@link #export} only appends to a bounded queue and returns. When the queue is full the oldest span is
 *       dropped and counted ({@link #dropped()}): recent spans are more useful than old ones, and the instrumented
 *       request must never wait for telemetry.</li>
 *   <li>A background (virtual) thread sends a batch when {@code batchSize} spans are queued or every
 *       {@code flushInterval}.</li>
 *   <li>Connection errors, 429 and 5xx are retried with exponential backoff ({@code maxRetries} times); a
 *       retried batch cannot duplicate spans because the collector is idempotent by span id. Any other 4xx is a
 *       bug in the payload and is not retried.</li>
 * </ul>
 *
 * @author Animesh Kumar Dubey
 */
public final class BatchingHttpExporter implements SpanExporter {

    private static final Logger log = LoggerFactory.getLogger(BatchingHttpExporter.class);

    /** Sleeps between retries; replaced in tests so they do not wait. */
    @FunctionalInterface
    public interface Sleeper {
        void sleep(Duration d) throws InterruptedException;
    }

    private final URI endpoint;
    private final String apiKey;
    private final Map<String, Object> resource;
    private final int capacity;
    private final int batchSize;
    private final Duration flushInterval;
    private final int maxRetries;
    private final Duration initialBackoff;
    private final HttpTransport transport;
    private final Sleeper sleeper;
    private final ObjectMapper json = new ObjectMapper();

    private final ArrayDeque<SpanData> queue = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition ready = lock.newCondition();
    private final ReentrantLock sendLock = new ReentrantLock();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final Thread worker;
    private volatile boolean running = true;

    public BatchingHttpExporter(URI endpoint, String apiKey, Map<String, Object> resource, int capacity,
                                int batchSize, Duration flushInterval, int maxRetries, Duration initialBackoff,
                                HttpTransport transport, Sleeper sleeper, boolean startWorker) {
        if (capacity < 1 || batchSize < 1) {
            throw new IllegalArgumentException("capacity and batchSize must be positive");
        }
        this.endpoint = endpoint;
        this.apiKey = apiKey;
        this.resource = Map.copyOf(resource);
        this.capacity = capacity;
        this.batchSize = batchSize;
        this.flushInterval = flushInterval;
        this.maxRetries = maxRetries;
        this.initialBackoff = initialBackoff;
        this.transport = transport;
        this.sleeper = sleeper;
        this.worker = startWorker ? Thread.ofVirtual().name("llmobs-exporter").start(this::loop) : null;
    }

    /** Defaults: 2048 queued spans, batches of 100, flush every second, 3 retries from 200 ms. */
    public static BatchingHttpExporter create(URI endpoint, String apiKey, Map<String, Object> resource) {
        return new BatchingHttpExporter(endpoint, apiKey, resource, 2048, 100, Duration.ofSeconds(1), 3,
                Duration.ofMillis(200), HttpTransport.jdk(Duration.ofSeconds(5)), d -> Thread.sleep(d.toMillis()),
                true);
    }

    @Override
    public void export(SpanData span) {
        lock.lock();
        try {
            if (queue.size() >= capacity) {
                queue.pollFirst();
                long n = dropped.incrementAndGet();
                if (n == 1 || n % 1000 == 0) {
                    log.warn("span queue full (capacity {}), dropped oldest span, dropped_total={}", capacity, n);
                }
            }
            queue.addLast(span);
            if (queue.size() >= batchSize) {
                ready.signal();
            }
        } finally {
            lock.unlock();
        }
    }

    private void loop() {
        while (running) {
            try {
                lock.lock();
                try {
                    if (queue.size() < batchSize) {
                        ready.await(flushInterval.toMillis(), TimeUnit.MILLISECONDS);
                    }
                } finally {
                    lock.unlock();
                }
                sendAvailable(false);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("exporter loop error: {}", e.toString());
            }
        }
    }

    /** Sends queued spans in batches until the queue is empty (all) or one batch was sent. */
    private void sendAvailable(boolean all) {
        sendLock.lock();
        try {
            do {
                List<SpanData> batch = take();
                if (batch.isEmpty()) {
                    return;
                }
                send(batch);
            } while (all);
        } finally {
            sendLock.unlock();
        }
    }

    private List<SpanData> take() {
        lock.lock();
        try {
            List<SpanData> batch = new ArrayList<>(Math.min(batchSize, queue.size()));
            while (batch.size() < batchSize && !queue.isEmpty()) {
                batch.add(queue.pollFirst());
            }
            return batch;
        } finally {
            lock.unlock();
        }
    }

    void send(List<SpanData> batch) {
        String body;
        try {
            body = json.writeValueAsString(SpanWire.batch(json, resource, batch));
        } catch (IOException e) {
            failed.addAndGet(batch.size());
            log.error("could not serialise span batch: {}", e.toString());
            return;
        }
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Content-Type", "application/json");
        if (apiKey != null && !apiKey.isBlank()) {
            headers.put("X-Api-Key", apiKey);
        }
        Duration backoff = initialBackoff;
        for (int attempt = 0; ; attempt++) {
            String error;
            try {
                HttpTransport.Response r = transport.post(endpoint, headers, body);
                if (r.status() >= 200 && r.status() < 300) {
                    int rej = rejectedCount(r.body());
                    sent.addAndGet(batch.size() - rej);
                    rejected.addAndGet(rej);
                    if (rej > 0) {
                        log.warn("collector rejected {} of {} spans: {}", rej, batch.size(), abbreviate(r.body()));
                    }
                    return;
                }
                if (r.status() != 429 && r.status() < 500) {
                    failed.addAndGet(batch.size());
                    log.error("collector refused batch of {} spans with HTTP {}: {}", batch.size(), r.status(),
                            abbreviate(r.body()));
                    return;
                }
                error = "HTTP " + r.status();
            } catch (IOException e) {
                error = e.toString();
            }
            if (attempt >= maxRetries) {
                failed.addAndGet(batch.size());
                log.warn("gave up on batch of {} spans after {} attempts: {}", batch.size(), attempt + 1, error);
                return;
            }
            retries.incrementAndGet();
            log.info("retrying span batch in {} ms (attempt {}): {}", backoff.toMillis(), attempt + 2, error);
            try {
                sleeper.sleep(backoff);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failed.addAndGet(batch.size());
                return;
            }
            backoff = backoff.multipliedBy(2);
        }
    }

    private int rejectedCount(String body) {
        try {
            JsonNode n = json.readTree(body);
            JsonNode rej = n.path("rejected");
            return rej.isArray() ? rej.size() : 0;
        } catch (IOException | RuntimeException e) {
            return 0;
        }
    }

    private static String abbreviate(String s) {
        return s == null ? "" : s.length() > 300 ? s.substring(0, 300) + "..." : s;
    }

    @Override
    public void flush() {
        sendAvailable(true);
    }

    @Override
    public void close() {
        running = false;
        if (worker != null) {
            // Wake the worker instead of interrupting it: an interrupt during an HTTP send or a retry backoff
            // would abandon that batch, so only a worker still busy after the grace period is interrupted.
            lock.lock();
            try {
                ready.signalAll();
            } finally {
                lock.unlock();
            }
            try {
                worker.join(Math.max(2000, flushInterval.toMillis() * 2));
                if (worker.isAlive()) {
                    worker.interrupt();
                    worker.join(2000);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        flush();
    }

    public int queued() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    public long dropped() {
        return dropped.get();
    }

    public long sent() {
        return sent.get();
    }

    public long rejected() {
        return rejected.get();
    }

    public long failed() {
        return failed.get();
    }

    public long retries() {
        return retries.get();
    }
}
