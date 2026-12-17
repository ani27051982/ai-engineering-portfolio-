package dev.akdubey.llmgateway.usage;

/** The slow part behind {@link AsyncUsageDispatcher}: a Kafka send or a Postgres write.
 *
 * @author Animesh Kumar Dubey
 */
public interface UsageEventHandler {

    void handle(UsageEvent event) throws Exception;

    /** Called once at shutdown after the buffer has drained (for example to flush a producer). */
    default void flush() {
    }

    String name();
}
