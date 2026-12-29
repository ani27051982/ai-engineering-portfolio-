package dev.akdubey.llmobs.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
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
 *   <li>Connection errors, 429 and 5xx are retried with exponential backoff ({@code maxRetries} times, not before
 *       the collector's {@code Retry-After}); a retried batch cannot duplicate spans because the collector is
 *       idempotent by span id. If the collector stays down, the background thread puts the batch back at the head of
 *       the queue and pauses, so a restart of the collector loses nothing that fits into the queue.
 *       {@link #flush()} and {@link #close()} give up instead of waiting.</li>
 *   <li>A batch is kept under {@value #MAX_BATCH_BYTES} bytes, and one refused with 413 (a proxy with a lower limit)
 *       is sent again in two halves. Any other 4xx is a bug in the payload and is not retried.</li>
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

    /** Half of the collector's 8 MiB body limit. */
    static final int MAX_BATCH_BYTES = 4_194_304;
    private static final Duration MAX_WAIT = Duration.ofSeconds(60);
    private static final Duration OUTAGE_PAUSE = Duration.ofSeconds(5);

    private enum Result { DONE, REFUSED_TOO_LARGE, UNREACHABLE }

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
    private final Condition closing = lock.newCondition();
    private final ReentrantLock sendLock = new ReentrantLock();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final Thread worker;
    private volatile boolean running = true;
    /** What the collector asked for in its last Retry-After; zero when it asked for nothing. */
    private volatile Duration retryAfter = Duration.ZERO;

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
                if (!sendAvailable(false)) {
                    pause();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("exporter loop error: {}", e.toString());
            }
        }
    }

    /** Waits before the next try after the collector stayed down; {@link #close()} ends the wait. */
    private void pause() throws InterruptedException {
        long left = (retryAfter.compareTo(OUTAGE_PAUSE) > 0 ? retryAfter : OUTAGE_PAUSE).toNanos();
        lock.lock();
        try {
            while (running && left > 0) {
                left = closing.awaitNanos(left);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Sends queued spans in batches until the queue is empty (all) or one batch was sent. Returns false when the
     * collector could not be reached: the background thread then keeps the batch, a flush counts it as failed.
     */
    private boolean sendAvailable(boolean all) {
        sendLock.lock();
        try {
            do {
                List<SpanData> batch = take();
                if (batch.isEmpty()) {
                    return true;
                }
                List<SpanData> left = send(batch);
                if (!left.isEmpty()) {
                    if (all) {
                        failed.addAndGet(left.size());
                    } else {
                        putBack(left);
                    }
                    return false;
                }
            } while (all);
            return true;
        } finally {
            sendLock.unlock();
        }
    }

    private void putBack(List<SpanData> batch) {
        lock.lock();
        try {
            for (int i = batch.size() - 1; i >= 0; i--) {
                if (queue.size() >= capacity) {
                    // The queue filled up meanwhile: what is left of the batch is the oldest.
                    dropped.addAndGet(i + 1L);
                    return;
                }
                queue.addFirst(batch.get(i));
            }
        } finally {
            lock.unlock();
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

    /** Returns the spans for which the collector could not be reached; every other outcome is counted here. */
    List<SpanData> send(List<SpanData> batch) {
        String body;
        Result result;
        try {
            body = json.writeValueAsString(SpanWire.batch(json, resource, batch));
            boolean split = batch.size() > 1 && body.getBytes(StandardCharsets.UTF_8).length > MAX_BATCH_BYTES;
            result = split ? Result.REFUSED_TOO_LARGE : post(batch, body);
        } catch (IOException | RuntimeException e) {
            // Whatever goes wrong in here must not reach the instrumented application.
            failed.addAndGet(batch.size());
            log.error("could not send span batch: {}", e.toString());
            return List.of();
        }
        if (result != Result.REFUSED_TOO_LARGE) {
            return result == Result.DONE ? List.of() : batch;
        }
        if (batch.size() == 1) {
            failed.incrementAndGet();
            log.error("collector refused a single span as too large span_id={}", batch.getFirst().spanId());
            return List.of();
        }
        int half = batch.size() / 2;
        List<SpanData> left = send(batch.subList(0, half));
        return left.isEmpty() ? send(batch.subList(half, batch.size()))
                : batch.subList(half - left.size(), batch.size());
    }

    private Result post(List<SpanData> batch, String body) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Content-Type", "application/json");
        if (apiKey != null && !apiKey.isBlank()) {
            headers.put("X-Api-Key", apiKey);
        }
        Duration backoff = initialBackoff;
        retryAfter = Duration.ZERO;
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
                    return Result.DONE;
                }
                if (r.status() == 413) {
                    return Result.REFUSED_TOO_LARGE;
                }
                if (r.status() != 429 && r.status() < 500) {
                    failed.addAndGet(batch.size());
                    log.error("collector refused batch of {} spans with HTTP {}: {}", batch.size(), r.status(),
                            abbreviate(r.body()));
                    return Result.DONE;
                }
                error = "HTTP " + r.status();
                retryAfter = seconds(r.retryAfter());
            } catch (IOException e) {
                error = e.toString();
            }
            if (attempt >= maxRetries) {
                log.warn("no answer for a batch of {} spans after {} attempts: {}", batch.size(), attempt + 1, error);
                return Result.UNREACHABLE;
            }
            retries.incrementAndGet();
            // Once the exporter closes the application is waiting, so the collector's wish no longer counts.
            Duration wait = !running || backoff.compareTo(retryAfter) > 0 ? backoff : retryAfter;
            log.info("retrying span batch in {} ms (attempt {}): {}", wait.toMillis(), attempt + 2, error);
            try {
                sleeper.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Result.UNREACHABLE;
            }
            backoff = backoff.multipliedBy(2);
        }
    }

    /** Retry-After in whole seconds, at most a minute; zero for anything else (an HTTP date, no header). */
    private static Duration seconds(String header) {
        try {
            long s = header == null ? 0 : Long.parseLong(header.strip());
            return Duration.ofSeconds(Math.max(0, Math.min(MAX_WAIT.toSeconds(), s)));
        } catch (NumberFormatException e) {
            return Duration.ZERO;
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
                closing.signalAll();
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
        if (!sendAvailable(true)) {
            List<SpanData> rest;
            while (!(rest = take()).isEmpty()) {
                failed.addAndGet(rest.size());
            }
        }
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
