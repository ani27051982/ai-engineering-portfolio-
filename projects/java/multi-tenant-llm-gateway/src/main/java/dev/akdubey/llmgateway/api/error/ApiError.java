package dev.akdubey.llmgateway.api.error;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.util.List;

/** Uniform error body returned for every non-2xx response.
 *
 * @author Animesh Kumar Dubey
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(int status, String error, String message, String path, Instant timestamp, List<String> details) {
}
