package dev.akdubey.llmgateway.tenant;

import java.util.Set;

/** Immutable view of a configured tenant.
 *
 * @author Animesh Kumar Dubey
 */
public record Tenant(
        String id,
        Set<String> allowedModels,
        int requestsPerMinute,
        long monthlyTokenBudget,
        Set<String> allowedTools) {

    public boolean allowsModel(String model) {
        return allowedModels.contains(model);
    }

    public boolean allowsTool(String tool) {
        return allowedTools.contains(tool);
    }
}
