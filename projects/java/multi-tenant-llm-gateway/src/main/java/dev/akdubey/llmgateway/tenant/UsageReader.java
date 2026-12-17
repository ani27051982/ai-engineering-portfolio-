package dev.akdubey.llmgateway.tenant;

/** Month-to-date usage of one tenant, as shown by {@code GET /v1/usage}.
 *
 * @author Animesh Kumar Dubey
 */
public interface UsageReader {

    UsageTracker.Snapshot snapshot(String tenantId);
}
