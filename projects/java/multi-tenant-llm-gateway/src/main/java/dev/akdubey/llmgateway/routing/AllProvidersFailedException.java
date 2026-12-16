package dev.akdubey.llmgateway.routing;

import dev.akdubey.llmgateway.api.dto.ChatResponse.RouteAttempt;
import java.util.List;

public class AllProvidersFailedException extends RuntimeException {

    private final List<RouteAttempt> attempts;

    public AllProvidersFailedException(String model, List<RouteAttempt> attempts) {
        super("No provider could serve model '" + model + "'");
        this.attempts = List.copyOf(attempts);
    }

    public List<RouteAttempt> attempts() {
        return attempts;
    }
}
