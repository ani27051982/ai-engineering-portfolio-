package dev.akdubey.ledger.statements;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import dev.akdubey.ledger.events.EventCodec;
import dev.akdubey.ledger.events.InvalidMessageException;
import dev.akdubey.ledger.events.PaymentEventMessage;
import dev.akdubey.ledger.outbox.LocalEventPublisher;
import dev.akdubey.ledger.outbox.OutboxMessage;
import dev.akdubey.ledger.outbox.OutboxPublisher;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.support.TestLedger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

/**
 * The merchant statement projection: aggregation per day and currency, dedupe by event id, and the listener's
 * ack-after-write contract.
 *
 * @author Animesh Kumar Dubey
 */
class StatementProjectionTest {

    static final String GROUP = "ledger-test.merchant-statements";

    @Test
    void buildsDailyStatementsFromTheOutboxAndIgnoresRedeliveries() {
        TestLedger t = new TestLedger();
        t.payments.createMerchant("juniper-tea", "Juniper Tea House", 290, 30L);
        var p = t.payments.create(t.payment("juniper-tea", 10_000, "USD", "c", true), Actor.LOCAL);
        t.payments.refund(p.id(), 1_000L, "late delivery", Actor.LOCAL);
        t.payments.create(t.payment("juniper-tea", 700, "USD", "decline", false), Actor.LOCAL);
        var v = t.payments.create(t.payment("juniper-tea", 900, "EUR", "c", false), Actor.LOCAL);
        t.payments.voidPayment(v.id(), Actor.LOCAL);

        List<OutboxMessage> outbox = t.outbox();
        LocalEventPublisher publisher = new LocalEventPublisher(t.codec, t.statements, GROUP);
        assertThat(publisher.publish(outbox).publishedIds()).hasSize(outbox.size());
        publisher.publish(outbox); // redelivery of everything

        List<MerchantStatement> s = t.statements.statements("juniper-tea");
        assertThat(s).hasSize(2);
        MerchantStatement usd = s.stream().filter(x -> x.currency().equals("USD")).findFirst().orElseThrow();
        assertThat(usd.day()).isEqualTo(LocalDate.of(2026, 12, 1));
        assertThat(usd.authorizedCount()).isEqualTo(1);
        assertThat(usd.capturedAmount()).isEqualTo(10_000);
        assertThat(usd.feeAmount()).isEqualTo(320);
        assertThat(usd.refundedAmount()).isEqualTo(1_000);
        assertThat(usd.failedCount()).isEqualTo(1);
        assertThat(usd.events()).isEqualTo(6); // created, authorized, captured, refund + created, failed
        MerchantStatement eur = s.stream().filter(x -> x.currency().equals("EUR")).findFirst().orElseThrow();
        assertThat(eur.voidedCount()).isEqualTo(1);
        assertThat(t.statements.processedCount(GROUP)).isEqualTo(outbox.size());
    }

    @Test
    void listenerAcksOnlyAfterTheProjectionWrite() {
        EventCodec codec = new EventCodec();
        InMemoryStatementProjection projection = new InMemoryStatementProjection();
        var metrics = new dev.akdubey.ledger.metrics.LedgerMetrics(
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        StatementsListener listener = new StatementsListener(codec, projection, GROUP, metrics);
        PaymentEventMessage e = new PaymentEventMessage(1, PaymentEventMessage.eventId("pay_0123456789abcdef01234567",
                2).toString(), "payment.authorized", "pay_0123456789abcdef01234567", "juniper-tea", 2, "CREATED",
                "AUTHORIZED", 500, "GBP", 0, "ltx_0123456789abcdef01234567", 500, 0, 0, 0, null,
                Instant.parse("2026-12-03T23:59:59Z").toString());
        Acknowledgment ack = mock(Acknowledgment.class);
        listener.onMessage(new ConsumerRecord<>("t", 0, 7L, e.paymentId(), codec.encode(e)), ack);
        verify(ack).acknowledge();
        assertThat(projection.statements("juniper-tea")).singleElement()
                .satisfies(s -> {
                    assertThat(s.authorizedAmount()).isEqualTo(500);
                    assertThat(s.day()).isEqualTo(LocalDate.of(2026, 12, 3)); // the UTC day, a second before midnight
                });
        // A redelivery of the same event is acknowledged and counted as a duplicate, not applied twice.
        Acknowledgment again = mock(Acknowledgment.class);
        listener.onMessage(new ConsumerRecord<>("t", 1, 3L, e.paymentId(), codec.encode(e)), again);
        verify(again).acknowledge();
        assertThat(projection.statements("juniper-tea").get(0).authorizedAmount()).isEqualTo(500);
        assertThat(metrics.count("ledger.statements.events", "result", "applied")).isEqualTo(1.0);
        assertThat(metrics.count("ledger.statements.events", "result", "duplicate")).isEqualTo(1.0);

        // A write that fails is not acknowledged, so Kafka delivers the event again.
        StatementProjection failing = mock(StatementProjection.class);
        when(failing.apply(any(), any())).thenThrow(new IllegalStateException("write failed"));
        Acknowledgment unwritten = mock(Acknowledgment.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new StatementsListener(codec, failing, GROUP, metrics)
                .onMessage(new ConsumerRecord<>("t", 0, 9L, e.paymentId(), codec.encode(e)), unwritten))
                .hasMessage("write failed");
        verifyNoInteractions(unwritten);

        Acknowledgment bad = mock(Acknowledgment.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> listener.onMessage(
                new ConsumerRecord<>("t", 0, 8L, "k", "{\"nope\":1}"), bad)).isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(bad);
    }

    @Test
    void publisherResultCoversTheWholeBatch() {
        OutboxPublisher.Result r = OutboxPublisher.Result.all(List.of());
        assertThat(r.failedId()).isNull();
    }
}
