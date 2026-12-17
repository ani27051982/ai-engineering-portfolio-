package dev.frauddecisioning.messaging;

/**
 * Wire format of topic {@code fraud.review-resolutions}, schema version 1
 * (schemas/fraud.review-resolutions.v1.schema.json): an analyst's verdict sent by a case-management tool.
 *
 * @author Animesh Kumar Dubey
 */
public record ReviewResolutionMessage(
        int schemaVersion,
        String resolutionId,
        String transactionId,
        String outcome,
        String note,
        String analyst) {
}
