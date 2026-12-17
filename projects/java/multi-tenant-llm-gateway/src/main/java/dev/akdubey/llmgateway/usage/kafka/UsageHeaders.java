package dev.akdubey.llmgateway.usage.kafka;

/** Record headers on {@code gateway.usage}.
 *
 * @author Animesh Kumar Dubey
 */
public final class UsageHeaders {

    /** Schema version of the value; consumers reject versions they do not know. */
    public static final String SCHEMA_VERSION = "schema-version";
    public static final String EVENT_TYPE = "event-type";
    /** Correlation id: the same value as the {@code X-Request-Id} response header. */
    public static final String REQUEST_ID = "x-request-id";
    public static final String CONTENT_TYPE = "content-type";

    public static final String TYPE = "gateway.usage";

    private UsageHeaders() {
    }
}
