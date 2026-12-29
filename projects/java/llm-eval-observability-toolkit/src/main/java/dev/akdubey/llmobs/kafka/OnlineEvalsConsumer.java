package dev.akdubey.llmobs.kafka;

import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.StoredSpan;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Consumer group {@code <prefix>.online-evals}: runs the online evaluators on each sampled span of
 * {@code <prefix>.spans.v1} and stores the verdicts. The offset is acknowledged (ack mode MANUAL_IMMEDIATE) only
 * after the verdicts are committed to the store; a redelivery after a crash finds the (span id, evaluator)
 * rows and adds nothing. Poison records go straight to the dead-letter topic; other failures are retried with
 * backoff by the container's error handler and dead-lettered after the last attempt; a store that is down is
 * waited out.
 *
 * @author Animesh Kumar Dubey
 */
public class OnlineEvalsConsumer {

    private static final Logger log = LoggerFactory.getLogger(OnlineEvalsConsumer.class);

    private final SpanMessages messages;
    private final OnlineEvaluator evaluator;
    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong evaluated = new AtomicLong();
    private final AtomicLong poison = new AtomicLong();

    public OnlineEvalsConsumer(SpanMessages messages, OnlineEvaluator evaluator) {
        this.messages = messages;
        this.evaluator = evaluator;
    }

    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        StoredSpan span;
        try {
            Header v = record.headers().lastHeader("schema-version");
            span = messages.parse(record.key(), v == null ? null : new String(v.value(), StandardCharsets.UTF_8),
                    record.value());
        } catch (PoisonMessageException e) {
            poison.incrementAndGet();
            log.warn("poison span message partition={} offset={} error={}", record.partition(), record.offset(),
                    e.getMessage());
            throw e;
        }
        List<EvalResult> results = evaluator.evaluate(span);
        processed.incrementAndGet();
        if (!results.isEmpty()) {
            evaluated.incrementAndGet();
        }
        ack.acknowledge();
    }

    public long processed() {
        return processed.get();
    }

    public long evaluated() {
        return evaluated.get();
    }

    public long poison() {
        return poison.get();
    }
}
