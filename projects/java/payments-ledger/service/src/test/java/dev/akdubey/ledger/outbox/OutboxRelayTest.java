package dev.akdubey.ledger.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.support.TestLedger;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The relay over the in-memory outbox with a fake publisher in place of Kafka: order, batching, and a failed send
 * keeping the rest for the next pass.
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

    final TestLedger t = new TestLedger();
    final FakePublisher publisher = new FakePublisher();
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    OutboxRelay relay(int batch) {
        return new OutboxRelay(t.store, publisher, batch, Duration.ofMillis(10), Duration.ofDays(7), meters);
    }

    void payments(int n) {
        t.payments.createMerchant("blue-heron-books", "Blue Heron Books", null, null);
        for (int i = 0; i < n; i++) {
            t.payments.create(t.payment("blue-heron-books", 100 + i, "USD", "c" + i, false), Actor.LOCAL);
        }
    }

    @Test
    void publishesTheBacklogInOrderAcrossBatches() {
        payments(3); // 2 events each
        assertThat(relay(4).drainOnce()).isEqualTo(6);
        assertThat(publisher.sent).extracting(OutboxMessage::id).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
        assertThat(publisher.sent.get(0).eventType()).isEqualTo("payment.created");
        assertThat(t.store.pendingCount()).isZero();
        assertThat(meters.get("ledger.outbox.published").counter().count()).isEqualTo(6);
    }

    @Test
    void aFailedSendKeepsItAndEverythingAfterIt() {
        payments(2);
        publisher.failing = true;
        publisher.failId = 3;
        OutboxRelay relay = relay(10);
        assertThat(relay.drainOnce()).isEqualTo(2);
        assertThat(t.store.pendingCount()).isEqualTo(2);
        assertThat(relay.failureCount()).isEqualTo(1);
        publisher.failing = false;
        assertThat(relay.drainOnce()).isEqualTo(2);
        assertThat(publisher.sent).extracting(OutboxMessage::id).containsExactly(1L, 2L, 3L, 4L);
    }

    @Test
    void purgesPublishedEventsAfterTheRetention() {
        payments(1);
        relay(10).drainOnce();
        assertThat(t.store.purgePublished(Duration.ofDays(7))).isZero();
        t.clock.advance(Duration.ofDays(8));
        assertThat(t.store.purgePublished(Duration.ofDays(7))).isEqualTo(2);
    }
}
