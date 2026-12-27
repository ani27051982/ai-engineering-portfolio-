package dev.akdubey.llmgateway.routing;

import dev.akdubey.llmgateway.api.dto.ChatResponse.RouteAttempt;
import java.util.List;

/**
 * Exception raised when no provider could serve a model, holding every route
 * attempt.
 *
 * @author Animesh Kumar Dubey
 */
public class AllProvidersFailedException extends RuntimeException {

    private final List<RouteAttempt> attempts;
    private final List<MeteredFailure> meteredFailures;

    public AllProvidersFailedException(String model, List<RouteAttempt> attempts,
                                       List<MeteredFailure> meteredFailures) {
        super("No provider could serve model '" + model + "'");
        this.attempts = List.copyOf(attempts);
        this.meteredFailures = List.copyOf(meteredFailures);
    }

    public List<RouteAttempt> attempts() {
        return attempts;
    }

    public List<MeteredFailure> meteredFailures() {
        return meteredFailures;
    }
}
