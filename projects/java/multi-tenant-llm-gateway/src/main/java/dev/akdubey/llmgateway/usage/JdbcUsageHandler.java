package dev.akdubey.llmgateway.usage;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Postgres without Kafka: the dispatcher thread writes each event straight to Postgres. While the
 * database is away it keeps trying the same event with backoff, so the events behind it wait in the
 * dispatcher's bounded buffer instead of being lost one by one. Shutdown interrupts the wait.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcUsageHandler implements UsageEventHandler {

    private static final Logger log = LoggerFactory.getLogger(JdbcUsageHandler.class);

    private final UsageRecorder recorder;
    private final Duration firstWait;
    private final Duration longestWait;
    private final AtomicLong retries = new AtomicLong();

    public JdbcUsageHandler(UsageRecorder recorder) {
        this(recorder, Duration.ofMillis(200), Duration.ofSeconds(5));
    }

    JdbcUsageHandler(UsageRecorder recorder, Duration firstWait, Duration longestWait) {
        this.recorder = recorder;
        this.firstWait = firstWait;
        this.longestWait = longestWait;
    }

    @Override
    public void handle(UsageEvent event) throws InterruptedException {
        Duration wait = firstWait;
        while (true) {
            try {
                recorder.record(event);
                return;
            } catch (RuntimeException e) {
                if (!DatabaseOutage.is(e)) {
                    throw e;
                }
                if (retries.incrementAndGet() % 20 == 1) {
                    log.warn("usage event {} waits for the database ({} retries so far): {}", event.requestId(),
                            retries.get(), e.toString());
                }
            }
            Thread.sleep(wait);
            wait = wait.multipliedBy(2).compareTo(longestWait) < 0 ? wait.multipliedBy(2) : longestWait;
        }
    }

    @Override
    public String name() {
        return "postgres";
    }
}
