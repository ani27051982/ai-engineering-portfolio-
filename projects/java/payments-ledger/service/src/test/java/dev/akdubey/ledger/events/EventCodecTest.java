package dev.akdubey.ledger.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Payment events against schemas/payment-events.v1.schema.json, both directions.
 *
 * @author Animesh Kumar Dubey
 */
class EventCodecTest {

    final EventCodec codec = new EventCodec();

    static PaymentEventMessage sample() {
        return new PaymentEventMessage(1, PaymentEventMessage.eventId("pay_0123456789abcdef01234567", 3).toString(),
                "payment.captured", "pay_0123456789abcdef01234567", "blue-heron-books", 3, "AUTHORIZED", "CAPTURED",
                10_000, "USD", 320, "ltx_0123456789abcdef01234567", 10_000, 10_000, 0, 0, null,
                "2026-12-01T09:00:00Z");
    }

    @Test
    void roundTripsAValidEventInSnakeCase() {
        String json = codec.encode(sample());
        assertThat(json).contains("\"event_type\":\"payment.captured\"", "\"ledger_transaction_id\"",
                "\"schema_version\":1");
        assertThat(codec.decode(json)).isEqualTo(sample());
    }

    @Test
    void eventIdsAreDeterministicPerPaymentAndSequence() {
        UUID a = PaymentEventMessage.eventId("pay_x", 1);
        assertThat(a).isEqualTo(PaymentEventMessage.eventId("pay_x", 1))
                .isNotEqualTo(PaymentEventMessage.eventId("pay_x", 2));
    }

    @Test
    void rejectsMessagesThatBreakTheSchema() {
        assertThatThrownBy(() -> codec.decode("not json")).isInstanceOf(InvalidMessageException.class);
        assertThatThrownBy(() -> codec.decode("[]")).isInstanceOf(InvalidMessageException.class);
        String json = codec.encode(sample());
        assertThatThrownBy(() -> codec.decode(json.replace("\"USD\"", "\"JPY\"")))
                .isInstanceOf(InvalidMessageException.class).hasMessageContaining("currency");
        assertThatThrownBy(() -> codec.decode(json.replace("\"amount\":10000", "\"amount\":-1")))
                .isInstanceOf(InvalidMessageException.class);
        assertThatThrownBy(() -> codec.decode(json.replace("}", ",\"surprise\":true}")))
                .isInstanceOf(InvalidMessageException.class);
        PaymentEventMessage s = sample();
        assertThatThrownBy(() -> codec.encode(new PaymentEventMessage(1, s.eventId(), "payment.exploded",
                s.paymentId(), s.merchantId(), 3, null, "CAPTURED", 1, "USD", 0, null, 0, 0, 0, 0, null,
                s.occurredAt()))).isInstanceOf(InvalidMessageException.class);
    }
}
