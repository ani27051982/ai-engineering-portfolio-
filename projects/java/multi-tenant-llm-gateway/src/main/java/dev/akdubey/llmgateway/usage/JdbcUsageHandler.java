package dev.akdubey.llmgateway.usage;

/** Postgres without Kafka: the dispatcher thread writes each event straight to Postgres.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcUsageHandler implements UsageEventHandler {

    private final UsageRecorder recorder;

    public JdbcUsageHandler(UsageRecorder recorder) {
        this.recorder = recorder;
    }

    @Override
    public void handle(UsageEvent event) {
        recorder.record(event);
    }

    @Override
    public String name() {
        return "postgres";
    }
}
