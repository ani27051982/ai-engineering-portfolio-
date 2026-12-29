package dev.frauddecisioning.messaging;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.ScoreResponse;
import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.store.InMemoryDecisionStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

/** Both consumers called the way the listener container calls them, with a mocked Acknowledgment.
 *
 * @author Animesh Kumar Dubey
 */
class ConsumerListenersTest {

    private static final Instant AT = Instant.parse("2026-12-16T09:00:00Z");
    private final MessageCodec codec = new MessageCodec();
    private final MessagingMetrics metrics = new MessagingMetrics(new SimpleMeterRegistry());

    private String decisionJson(String id, Decision decision) {
        return codec.encodeDecisionEvent(new DecisionEvent(1, DecisionEvent.Type.DECISION, AT, id, "acct-1",
                tx(id, "acct-1", "899.00", T0), decision, 0.73, List.of("NEW_DEVICE"), false, "fraud-lr-1.0.0"));
    }

    private String resolvedJson(String id, Decision outcome) {
        return codec.encodeDecisionEvent(new DecisionEvent(2, DecisionEvent.Type.REVIEW_RESOLVED, AT.plusSeconds(60),
                id, "acct-1", null, outcome, null, List.of(), false, null));
    }

    private static ConsumerRecord<String, String> record(String topic, String value) {
        return new ConsumerRecord<>(topic, 0, 0L, "acct-1", value);
    }

    @Test
    void notifierOpensAndClosesCasesAndAcksAfterEachMessage() {
        InMemoryCaseNotifications cases = new InMemoryCaseNotifications();
        ReviewNotifierListener listener = new ReviewNotifierListener(codec, cases, metrics, "fraud-review-notifier");
        Acknowledgment ack = mock(Acknowledgment.class);

        listener.onMessage(record("fraud.decisions", decisionJson("tx-1", Decision.REVIEW)), ack);
        assertThat(cases.find("tx-1")).get().extracting(CaseNotification::status)
                .isEqualTo(CaseNotification.Status.OPEN);

        listener.onMessage(record("fraud.decisions", decisionJson("tx-2", Decision.APPROVE)), ack);
        listener.onMessage(record("fraud.decisions", resolvedJson("tx-1", Decision.DECLINE)), ack);

        assertThat(cases.find("tx-1")).get().satisfies(c -> {
            assertThat(c.status()).isEqualTo(CaseNotification.Status.CLOSED);
            assertThat(c.outcome()).isEqualTo(Decision.DECLINE);
            assertThat(c.score()).isEqualTo(0.73);
        });
        assertThat(cases.find("tx-2")).isEmpty();
        verify(ack, times(3)).acknowledge();
        assertThat(metrics.snapshot()).containsEntry("consumed|review-notifier|applied", 2L)
                .containsEntry("consumed|review-notifier|ignored", 1L);
    }

    @Test
    void notifierTreatsARedeliveredEventAsADuplicate() {
        InMemoryCaseNotifications cases = new InMemoryCaseNotifications();
        ReviewNotifierListener listener = new ReviewNotifierListener(codec, cases, metrics, "g");
        Acknowledgment ack = mock(Acknowledgment.class);
        String json = decisionJson("tx-1", Decision.REVIEW);

        listener.onMessage(record("fraud.decisions", json), ack);
        listener.onMessage(record("fraud.decisions", json), ack);

        assertThat(cases.list(Optional.empty())).hasSize(1);
        verify(ack, times(2)).acknowledge();
        assertThat(metrics.snapshot()).containsEntry("consumed|review-notifier|duplicate", 1L);
    }

    @Test
    void notifierRejectsAPoisonMessageWithoutAcknowledgingIt() {
        ReviewNotifierListener listener = new ReviewNotifierListener(codec, new InMemoryCaseNotifications(), metrics,
                "g");
        Acknowledgment ack = mock(Acknowledgment.class);

        assertThatThrownBy(() -> listener.onMessage(record("fraud.decisions", "{\"hello\":"), ack))
                .isInstanceOf(InvalidMessageException.class);
        verify(ack, never()).acknowledge();
    }

    private InMemoryDecisionStore storeWithPendingReview(String id) {
        Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
        InMemoryDecisionStore store = new InMemoryDecisionStore(new EventLog(clock, List.of()), new ReviewQueue(clock),
                codec);
        store.recordDecision(tx(id, "acct-1", "899.00", T0),
                new ScoreResponse(id, Decision.REVIEW, 0.73, List.of("NEW_DEVICE"), "m", 1.0, false));
        return store;
    }

    private String resolution(String id, String outcome) {
        return codec.encodeResolution(new ReviewResolutionMessage(1, "res-" + id, id, outcome, "checked", "analyst-7"));
    }

    @Test
    void resolutionConsumerResolvesTheCaseAndRecordsTheEvent() {
        InMemoryDecisionStore store = storeWithPendingReview("tx-r");
        ReviewResolutionListener listener = new ReviewResolutionListener(codec, store, metrics);
        Acknowledgment ack = mock(Acknowledgment.class);

        listener.onMessage(record("fraud.review-resolutions", resolution("tx-r", "DECLINE")), ack);
        listener.onMessage(record("fraud.review-resolutions", resolution("tx-r", "DECLINE")), ack);

        assertThat(store.findReview("tx-r")).get().satisfies(c -> {
            assertThat(c.status()).isEqualTo(ReviewCase.Status.RESOLVED);
            assertThat(c.note()).isEqualTo("[analyst-7] checked");
            assertThat(c.resolvedBy()).isEqualTo("analyst-7");
        });
        assertThat(store.recentEvents(10)).extracting(DecisionEvent::type)
                .containsExactly(DecisionEvent.Type.DECISION, DecisionEvent.Type.REVIEW_RESOLVED);
        verify(ack, times(2)).acknowledge();
        assertThat(metrics.snapshot()).containsEntry("consumed|review-resolutions|applied", 1L)
                .containsEntry("consumed|review-resolutions|duplicate", 1L);
    }

    @Test
    void conflictingOrUnknownResolutionsAreNotAcknowledged() {
        InMemoryDecisionStore store = storeWithPendingReview("tx-r");
        ReviewResolutionListener listener = new ReviewResolutionListener(codec, store, metrics);
        Acknowledgment ack = mock(Acknowledgment.class);
        listener.onMessage(record("fraud.review-resolutions", resolution("tx-r", "DECLINE")), ack);

        assertThatThrownBy(() -> listener.onMessage(record("fraud.review-resolutions", resolution("tx-r", "APPROVE")),
                ack)).isInstanceOf(ResolutionConflictException.class);
        assertThatThrownBy(() -> listener.onMessage(record("fraud.review-resolutions", resolution("nope", "APPROVE")),
                ack)).isInstanceOf(InvalidMessageException.class).hasMessageContaining("No review case");
        verify(ack, times(1)).acknowledge();
    }
}
