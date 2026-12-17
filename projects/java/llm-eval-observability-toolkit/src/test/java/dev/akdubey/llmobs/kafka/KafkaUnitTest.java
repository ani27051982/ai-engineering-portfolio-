package dev.akdubey.llmobs.kafka;

import static dev.akdubey.llmobs.support.TestSpans.T0;
import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.llm;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.config.EvaluatorSettings;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.evals.CachedJudge;
import dev.akdubey.llmobs.evals.Evaluators;
import dev.akdubey.llmobs.evals.InMemoryJudgeCache;
import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.evals.StandInJudge;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.OutboxMessage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;

/**
 * Kafka pieces without a broker: message parsing and poison detection, the outbox relay's partial-failure handling
 * and the consumer's acknowledge-after-write order.
 *
 * @author Animesh Kumar Dubey
 */
class KafkaUnitTest {

    private static final String T = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String TOPIC = "llmobs-java.spans.v1";
    private final ObjectMapper json = new ObjectMapper();
    private final InMemoryStore store = new InMemoryStore();
    private final SpanMessages messages = new SpanMessages(json);
    private final Clock clock = Clock.fixed(T0, ZoneOffset.UTC);

    private List<OutboxMessage> ingest(ObjectNode... spans) {
        new Collector(store, new SpanValidator(), PriceTable.load(), new LlmobsMetrics(new SimpleMeterRegistry()),
                json, clock, TOPIC).ingest(batch(spans), "cid");
        List<OutboxMessage> out = new ArrayList<>();
        store.relayOutbox(100, b -> {
            out.addAll(b);
            return List.of();
        });
        return out;
    }

    @Test
    void poisonMessagesAreRecognised() {
        OutboxMessage m = ingest(llm(T, "00f067aa0ba902b8", null, "support.answer", "standin-pro", 0, 100, "a"))
                .getFirst();
        assertThat(messages.parse(T, "1", m.payload()).spanId()).isEqualTo("00f067aa0ba902b8");
        assertThatThrownBy(() -> messages.parse(T, "2", m.payload())).isInstanceOf(PoisonMessageException.class)
                .hasMessageContaining("schema-version");
        assertThatThrownBy(() -> messages.parse(T, null, m.payload())).isInstanceOf(PoisonMessageException.class);
        assertThatThrownBy(() -> messages.parse(T, "1", null)).isInstanceOf(PoisonMessageException.class);
        assertThatThrownBy(() -> messages.parse(T, "1", "{not json")).isInstanceOf(PoisonMessageException.class)
                .hasMessageContaining("not JSON");
        assertThatThrownBy(() -> messages.parse(T, "1", "{\"schema_version\":1}"))
                .isInstanceOf(PoisonMessageException.class).hasMessageContaining("schema violations");
        assertThatThrownBy(() -> messages.parse("ffff", "1", m.payload())).isInstanceOf(PoisonMessageException.class)
                .hasMessageContaining("trace id");
    }

    @Test
    @SuppressWarnings("unchecked")
    void relayMarksOnlyTheMessagesKafkaAcknowledged() {
        ingest(llm(T, "00f067aa0ba902b1", null, "r", "standin-pro", 0, 10, "a"),
                llm(T, "00f067aa0ba902b2", null, "r", "standin-pro", 0, 10, "b"),
                llm(T, "00f067aa0ba902b3", null, "r", "standin-pro", 0, 10, "c"));
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        List<ProducerRecord<String, String>> sent = new ArrayList<>();
        int[] calls = {0};
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            sent.add(inv.getArgument(0));
            return ++calls[0] == 2 ? CompletableFuture.failedFuture(new IllegalStateException("broker down"))
                    : CompletableFuture.completedFuture(mock(SendResult.class));
        });
        OutboxRelay relay = new OutboxRelay(store, kafka, 10);
        assertThat(relay.relayOnce()).isEqualTo(1);
        assertThat(relay.failures()).isEqualTo(1);
        assertThat(store.outboxPending()).isEqualTo(2);
        ProducerRecord<String, String> first = sent.getFirst();
        assertThat(first.topic()).isEqualTo(TOPIC);
        assertThat(first.key()).isEqualTo(T);
        assertThat(new String(first.headers().lastHeader("schema-version").value(), StandardCharsets.UTF_8))
                .isEqualTo("1");
        assertThat(relay.relayOnce()).isEqualTo(2);
        assertThat(store.outboxPending()).isZero();
        assertThat(relay.published()).isEqualTo(3);
    }

    @Test
    void consumerAcknowledgesAfterEvaluatingAndRethrowsPoison() {
        OutboxMessage m = ingest(llm(T, "00f067aa0ba902b8", null, "support.answer", "standin-pro", 0, 100,
                "Your order BF-1 shipped on Monday.")).getFirst();
        EvaluatorSettings settings = EvaluatorSettings.load();
        OnlineEvaluator evaluator = new OnlineEvaluator(new Evaluators(settings,
                new CachedJudge(new StandInJudge(settings), new InMemoryJudgeCache())), store,
                new LlmobsMetrics(new SimpleMeterRegistry()), clock);
        OnlineEvalsConsumer consumer = new OnlineEvalsConsumer(messages, evaluator);

        ConsumerRecord<String, String> ok = new ConsumerRecord<>(TOPIC, 0, 7, T, m.payload());
        ok.headers().add("schema-version", "1".getBytes(StandardCharsets.UTF_8));
        Acknowledgment ack = mock(Acknowledgment.class);
        consumer.onMessage(ok, ack);
        verify(ack).acknowledge();
        assertThat(store.evalResultsForTrace(T)).isNotEmpty();
        assertThat(consumer.processed()).isEqualTo(1);
        assertThat(consumer.evaluated()).isEqualTo(1);

        ConsumerRecord<String, String> bad = new ConsumerRecord<>(TOPIC, 0, 8, T, "garbage");
        bad.headers().add("schema-version", "1".getBytes(StandardCharsets.UTF_8));
        Acknowledgment badAck = mock(Acknowledgment.class);
        assertThatThrownBy(() -> consumer.onMessage(bad, badAck)).isInstanceOf(PoisonMessageException.class);
        verify(badAck, never()).acknowledge();
        assertThat(consumer.poison()).isEqualTo(1);
    }
}
