package dev.frauddecisioning.outbox;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;

import dev.frauddecisioning.TestData;
import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.ScoreResponse;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.store.InMemoryDecisionStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The relay over the in-memory outbox (the event log) with a fake publisher in place of Kafka.
 *
 * @author Animesh Kumar Dubey
 */
class OutboxRelayTest {

    /** Records what it was given; fails the message with id {@code failId} while {@code failing} is set. */
    static final class FakePublisher implements OutboxPublisher {
        final List<OutboxMessage> sent = new ArrayList<>();
        long failId = -1;
        boolean failing;

        @Override
        public Result publish(List<OutboxMessage> batch) {
            List<Long> ok = new ArrayList<>();
            for (OutboxMessage m : batch) {
                if (failing && m.id() == failId) {
                    return new Result(ok, m.id(), "broker unavailable");
                }
                sent.add(m);
                ok.add(m.id());
            }
            return new Result(ok, null, null);
        }
    }

    private final Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
    private final InMemoryDecisionStore store = new InMemoryDecisionStore(new EventLog(clock, List.of()),
            new ReviewQueue(clock), new MessageCodec());
    private final FakePublisher publisher = new FakePublisher();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    private OutboxRelay relay(int batchSize) {
        return new OutboxRelay(store, publisher, batchSize, Duration.ofMillis(10), Duration.ofDays(7), meters);
    }

    private void decide(String id, String account, Decision decision) {
        store.recordDecision(tx(id, account, "50.00", T0),
                new ScoreResponse(id, decision, 0.5, List.of(), "m-1", 1.0, false));
    }

    @Test
    void publishesTheWholeBacklogInOrderKeyedByAccount() {
        for (int i = 1; i <= 7; i++) {
            decide("tx-" + i, "acct-" + (i % 2), Decision.APPROVE);
        }

        int published = relay(3).drainOnce();

        assertThat(published).isEqualTo(7);
        assertThat(publisher.sent).extracting(OutboxMessage::transactionId)
                .containsExactly("tx-1", "tx-2", "tx-3", "tx-4", "tx-5", "tx-6", "tx-7");
        assertThat(publisher.sent).extracting(OutboxMessage::key).startsWith("acct-1", "acct-0", "acct-1");
        assertThat(publisher.sent.get(0).eventType()).isEqualTo("DECISION");
        assertThat(store.pendingCount()).isZero();
        assertThat(meters.get("fraud.outbox.published").counter().count()).isEqualTo(7);
        assertThat(meters.get("fraud.outbox.pending").gauge().value()).isZero();
    }

    @Test
    void aFailedSendKeepsItAndEverythingAfterItForTheNextPass() {
        for (int i = 1; i <= 5; i++) {
            decide("tx-" + i, "acct-1", Decision.APPROVE);
        }
        publisher.failing = true;
        publisher.failId = 3;
        OutboxRelay relay = relay(10);

        assertThat(relay.drainOnce()).isEqualTo(2);
        assertThat(store.pendingCount()).isEqualTo(3);
        assertThat(relay.failureCount()).isEqualTo(1);

        publisher.failing = false;
        assertThat(relay.drainOnce()).isEqualTo(3);
        assertThat(publisher.sent).extracting(OutboxMessage::transactionId)
                .containsExactly("tx-1", "tx-2", "tx-3", "tx-4", "tx-5");
        assertThat(store.pendingCount()).isZero();
    }

    @Test
    void reviewResolutionsFollowTheirDecisionOnTheSameKey() {
        decide("tx-r", "acct-9", Decision.REVIEW);
        store.resolveReview("tx-r", Decision.DECLINE, "confirmed fraud", TestData.REVIEWER);

        relay(10).drainOnce();

        assertThat(publisher.sent).extracting(OutboxMessage::eventType).containsExactly("DECISION", "REVIEW_RESOLVED");
        assertThat(publisher.sent).extracting(OutboxMessage::key).containsOnly("acct-9");
        assertThat(publisher.sent.get(1).payload()).contains("\"decision\":\"DECLINE\"").doesNotContain("confirmed");
    }

    @Test
    void startAndStopRunTheBackgroundLoopAndDrainOnShutdown() throws Exception {
        OutboxRelay relay = relay(10);
        relay.start();
        decide("tx-1", "acct-1", Decision.APPROVE);
        long deadline = System.currentTimeMillis() + 5_000;
        while (publisher.sent.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        decide("tx-2", "acct-1", Decision.APPROVE);
        relay.stop();

        assertThat(relay.isRunning()).isFalse();
        assertThat(publisher.sent).extracting(OutboxMessage::transactionId).containsExactly("tx-1", "tx-2");
    }
}
