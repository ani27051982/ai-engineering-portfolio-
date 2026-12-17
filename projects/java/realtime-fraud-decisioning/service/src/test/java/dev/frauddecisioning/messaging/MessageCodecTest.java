package dev.frauddecisioning.messaging;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.events.DecisionEvent;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests for the message codec: schema round trips, deterministic event ids and
 * validation of bad messages.
 *
 * @author Animesh Kumar Dubey
 */
class MessageCodecTest {

    private final MessageCodec codec = new MessageCodec();
    private static final Instant AT = Instant.parse("2026-12-16T09:00:00Z");

    static DecisionEvent decision(String id, String account, Decision decision) {
        return new DecisionEvent(1, DecisionEvent.Type.DECISION, AT, id, account,
                tx(id, account, "899.00", "electronics", "GB", "dev-b", T0), decision, 0.730733,
                List.of("HIGH_AMOUNT", "NEW_DEVICE"), false, "fraud-lr-1.0.0");
    }

    @Test
    void decisionEventRoundTripsThroughTheSchema() {
        String json = codec.encodeDecisionEvent(decision("tx-1", "acct-1", Decision.REVIEW));

        DecisionEventMessage m = codec.decodeDecisionEvent(json);

        assertThat(m.schemaVersion()).isEqualTo(1);
        assertThat(m.eventType()).isEqualTo("DECISION");
        assertThat(m.accountId()).isEqualTo("acct-1");
        assertThat(m.decision()).isEqualTo("REVIEW");
        assertThat(m.transaction().amount()).isEqualTo("899.00");
        assertThat(m.eventId()).isEqualTo(MessageCodec.eventId(DecisionEvent.Type.DECISION, "tx-1").toString());
        assertThat(codec.toEvent(7, m)).isEqualTo(new DecisionEvent(7, DecisionEvent.Type.DECISION, AT, "tx-1",
                "acct-1", decision("tx-1", "acct-1", Decision.REVIEW).transaction(), Decision.REVIEW, 0.730733,
                List.of("HIGH_AMOUNT", "NEW_DEVICE"), false, "fraud-lr-1.0.0"));
    }

    @Test
    void eventIdsAreDeterministicPerTypeAndTransaction() {
        assertThat(MessageCodec.eventId(DecisionEvent.Type.DECISION, "tx-1"))
                .isEqualTo(MessageCodec.eventId(DecisionEvent.Type.DECISION, "tx-1"))
                .isNotEqualTo(MessageCodec.eventId(DecisionEvent.Type.REVIEW_RESOLVED, "tx-1"))
                .isNotEqualTo(MessageCodec.eventId(DecisionEvent.Type.DECISION, "tx-2"));
    }

    @Test
    void reviewResolvedEventHasNoTransaction() {
        DecisionEvent resolved = new DecisionEvent(2, DecisionEvent.Type.REVIEW_RESOLVED, AT, "tx-1", "acct-1", null,
                Decision.DECLINE, null, List.of(), false, null);

        DecisionEventMessage m = codec.decodeDecisionEvent(codec.encodeDecisionEvent(resolved));

        assertThat(m.transaction()).isNull();
        assertThat(m.decision()).isEqualTo("DECLINE");
    }

    @Test
    void producerSideValidationRejectsAnEventThatBreaksTheSchema() {
        DecisionEvent noAccount = new DecisionEvent(1, DecisionEvent.Type.DECISION, AT, "tx-1", null,
                tx("tx-1", "acct-1", "10.00", T0), Decision.APPROVE, 0.1, List.of(), false, "m");
        DecisionEvent resolvedToReview = new DecisionEvent(2, DecisionEvent.Type.REVIEW_RESOLVED, AT, "tx-1", "acct-1",
                null, Decision.REVIEW, null, List.of(), false, null);

        assertThatThrownBy(() -> codec.encodeDecisionEvent(noAccount))
                .isInstanceOf(InvalidMessageException.class).hasMessageContaining("accountId");
        assertThatThrownBy(() -> codec.encodeDecisionEvent(resolvedToReview))
                .isInstanceOf(InvalidMessageException.class);
    }

    @Test
    void consumerSideRejectsGarbageWrongVersionsAndMissingFields() {
        String valid = codec.encodeDecisionEvent(decision("tx-1", "acct-1", Decision.APPROVE));

        assertThatThrownBy(() -> codec.decodeDecisionEvent("not json"))
                .isInstanceOf(InvalidMessageException.class).hasMessageStartingWith("Not valid JSON");
        assertThatThrownBy(() -> codec.decodeDecisionEvent(valid.replace("\"schemaVersion\":1", "\"schemaVersion\":2")))
                .isInstanceOf(InvalidMessageException.class).hasMessageContaining("Unsupported schemaVersion");
        assertThatThrownBy(() -> codec.decodeDecisionEvent(valid.replace("\"decision\":\"APPROVE\"",
                "\"decision\":\"MAYBE\"")))
                .isInstanceOf(InvalidMessageException.class).hasMessageContaining("fraud.decisions v1 schema");
        assertThatThrownBy(() -> codec.decodeDecisionEvent(""))
                .isInstanceOf(InvalidMessageException.class);
    }

    @Test
    void unknownExtraFieldsAreTolerated() {
        String valid = codec.encodeDecisionEvent(decision("tx-1", "acct-1", Decision.APPROVE));
        String withExtra = valid.replaceFirst("\\{", "{\"addedInALaterRelease\":true,");

        assertThat(codec.decodeDecisionEvent(withExtra).transactionId()).isEqualTo("tx-1");
    }

    @Test
    void resolutionMessagesAreValidated() {
        String json = codec.encodeResolution(new ReviewResolutionMessage(1, "res-1", "tx-1", "DECLINE", "fraud",
                "analyst-7"));

        assertThat(codec.decodeResolution(json).outcome()).isEqualTo("DECLINE");
        assertThatThrownBy(() -> codec.decodeResolution(json.replace("DECLINE", "REVIEW")))
                .isInstanceOf(InvalidMessageException.class);
        assertThatThrownBy(() -> codec.decodeResolution("{\"schemaVersion\":1,\"transactionId\":\"tx-1\"}"))
                .isInstanceOf(InvalidMessageException.class).hasMessageContaining("outcome");
    }
}
