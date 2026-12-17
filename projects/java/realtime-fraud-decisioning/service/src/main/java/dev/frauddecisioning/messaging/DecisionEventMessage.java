package dev.frauddecisioning.messaging;

import java.util.List;

/**
 * Wire format of topic {@code fraud.decisions}, schema version 1 (schemas/fraud.decisions.v1.schema.json).
 * Amounts travel as strings so no consumer parses money as a binary float.
 *
 * @author Animesh Kumar Dubey
 */
public record DecisionEventMessage(
        int schemaVersion,
        String eventId,
        String eventType,
        String occurredAt,
        String transactionId,
        String accountId,
        String decision,
        Double score,
        List<String> reasons,
        boolean fallbackUsed,
        String modelVersion,
        TransactionPayload transaction) {

    public record TransactionPayload(String amount, String currency, String merchantCategory, String country,
                                     String deviceId, String timestamp) {
    }
}
