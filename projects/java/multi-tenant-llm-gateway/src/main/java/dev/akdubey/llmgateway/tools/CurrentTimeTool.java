package dev.akdubey.llmgateway.tools;

import java.time.Clock;
import java.time.Instant;
import org.springframework.stereotype.Component;

@Component
public class CurrentTimeTool implements Tool {

    private final Clock clock;

    public CurrentTimeTool(Clock clock) {
        this.clock = clock;
    }

    @Override
    public String name() {
        return "current_time";
    }

    @Override
    public String description() {
        return "Returns the current UTC time in ISO-8601 format. Takes no arguments.";
    }

    @Override
    public String execute(String arguments) {
        return Instant.now(clock).toString();
    }
}
