package dev.akdubey.llmobs.sdk;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The batching HTTP exporter: batches, bounded queue that drops the oldest, retries with backoff, no retry on 4xx,
 * and a close that lets an in-flight batch finish.
 *
 * @author Animesh Kumar Dubey
 */
class ExporterTest {

    private final ObjectMapper json = new ObjectMapper();
    private final List<JsonNode> posted = new ArrayList<>();
    private final List<Duration> sleeps = new ArrayList<>();

    private BatchingHttpExporter exporter(int capacity, int batchSize, HttpTransport transport) {
        return new BatchingHttpExporter(URI.create("http://collector.test/v1/traces"), "key-1",
                SpanWire.resource("svc"), capacity, batchSize, Duration.ofSeconds(60), 3, Duration.ofMillis(100),
                transport, sleeps::add, false);
    }

    private static SpanData span(int i) {
        return new SpanData(String.format("%032x", 1), String.format("%016x", i + 1), null, "s" + i, "chain",
                1_000L * i, 1_000L * i + 10, "OK", null, Map.of(), null, null, null);
    }

    private HttpTransport recording(int status) {
        return (uri, headers, body) -> {
            assertThat(headers).containsEntry("X-Api-Key", "key-1");
            posted.add(json.readTree(body));
            return new HttpTransport.Response(status, "{}");
        };
    }

    @Test
    void sendsQueuedSpansInBatches() {
        BatchingHttpExporter e = exporter(100, 2, recording(200));
        for (int i = 0; i < 5; i++) {
            e.export(span(i));
        }
        e.flush();
        assertThat(posted).hasSize(3);
        assertThat(posted.get(0).path("spans")).hasSize(2);
        assertThat(posted.get(2).path("spans")).hasSize(1);
        assertThat(e.sent()).isEqualTo(5);
        assertThat(e.dropped()).isZero();
    }

    @Test
    void fullQueueDropsTheOldestAndCountsIt() {
        BatchingHttpExporter e = exporter(3, 10, recording(200));
        for (int i = 0; i < 5; i++) {
            e.export(span(i));
        }
        assertThat(e.dropped()).isEqualTo(2);
        e.flush();
        assertThat(posted.getFirst().path("spans").get(0).path("name").asText()).isEqualTo("s2");
    }

    @Test
    void retriesServerErrorsWithBackoffThenSucceeds() {
        AtomicInteger calls = new AtomicInteger();
        BatchingHttpExporter e = exporter(10, 10, (uri, h, b) -> {
            if (calls.incrementAndGet() < 3) {
                return new HttpTransport.Response(503, "busy");
            }
            return new HttpTransport.Response(200, "{}");
        });
        e.export(span(0));
        e.flush();
        assertThat(calls.get()).isEqualTo(3);
        assertThat(e.sent()).isEqualTo(1);
        assertThat(e.retries()).isEqualTo(2);
        assertThat(sleeps).hasSize(2);
        assertThat(sleeps.get(1)).isGreaterThan(sleeps.get(0));
    }

    @Test
    void connectionErrorsAreRetriedAndThenGivenUp() {
        AtomicInteger calls = new AtomicInteger();
        BatchingHttpExporter e = exporter(10, 10, (uri, h, b) -> {
            calls.incrementAndGet();
            throw new IOException("connection refused");
        });
        e.export(span(0));
        e.flush();
        assertThat(calls.get()).isEqualTo(4);
        assertThat(e.failed()).isEqualTo(1);
    }

    @Test
    void clientErrorsAreNotRetried() {
        AtomicInteger calls = new AtomicInteger();
        BatchingHttpExporter e = exporter(10, 10, (uri, h, b) -> {
            calls.incrementAndGet();
            return new HttpTransport.Response(400, "{\"error\":\"bad\"}");
        });
        e.export(span(0));
        e.flush();
        assertThat(calls.get()).isEqualTo(1);
        assertThat(e.failed()).isEqualTo(1);
        assertThat(e.retries()).isZero();
    }

    @Test
    void closeWaitsForTheBatchTheWorkerIsSending() throws Exception {
        CountDownLatch inFlight = new CountDownLatch(1);
        AtomicInteger delivered = new AtomicInteger();
        BatchingHttpExporter e = new BatchingHttpExporter(URI.create("http://collector.test/v1/traces"), "key-1",
                SpanWire.resource("svc"), 100, 2, Duration.ofMillis(20), 3, Duration.ofMillis(10),
                (uri, headers, body) -> {
                    inFlight.countDown();
                    try {
                        Thread.sleep(300);
                    } catch (InterruptedException ex) {
                        throw new IOException("send interrupted", ex);
                    }
                    delivered.addAndGet(json.readTree(body).path("spans").size());
                    return new HttpTransport.Response(200, "{}");
                }, d -> Thread.sleep(d.toMillis()), true);
        for (int i = 0; i < 4; i++) {
            e.export(span(i));
        }
        assertThat(inFlight.await(5, TimeUnit.SECONDS)).isTrue();
        e.close();
        assertThat(delivered.get()).isEqualTo(4);
        assertThat(e.sent()).isEqualTo(4);
        assertThat(e.failed()).isZero();
    }
}
