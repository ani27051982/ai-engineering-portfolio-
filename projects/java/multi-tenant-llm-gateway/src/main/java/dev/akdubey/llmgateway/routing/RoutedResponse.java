package dev.akdubey.llmgateway.routing;

import dev.akdubey.llmgateway.api.dto.ChatResponse.RouteAttempt;
import dev.akdubey.llmgateway.provider.ProviderResponse;
import java.util.List;

/** Successful routing outcome: which target served the call, every attempt made, and the failed ones that cost tokens.
 *
 * @author Animesh Kumar Dubey
 */
public record RoutedResponse(ProviderResponse response, String provider, String providerModel, List<RouteAttempt> attempts,
                             List<MeteredFailure> meteredFailures) {
}
