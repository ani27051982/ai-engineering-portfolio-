package dev.frauddecisioning.messaging;

/** Kafka header names set by the outbox relay on every fraud.decisions record.
 *
 * @author Animesh Kumar Dubey
 */
public final class MessageHeaders {

    public static final String EVENT_ID = "event-id";
    public static final String EVENT_TYPE = "event-type";
    public static final String SCHEMA_VERSION = "schema-version";
    /** The transaction id: the business correlation id from the score request to the review notification. */
    public static final String CORRELATION_ID = "correlation-id";
    public static final String OUTBOX_ID = "outbox-id";
    public static final String CONTENT_TYPE = "content-type";

    private MessageHeaders() {
    }
}
