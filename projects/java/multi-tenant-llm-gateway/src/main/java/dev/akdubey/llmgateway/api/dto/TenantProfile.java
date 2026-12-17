package dev.akdubey.llmgateway.api.dto;

import dev.akdubey.llmgateway.tenant.Tenant;
import java.util.List;

/**
 * The calling tenant's policy, as returned by {@code GET /v1/tenant}: what a client (for example the web console)
 * may offer the user. Lists are sorted for stable output.
 *
 * @author Animesh Kumar Dubey
 */
public record TenantProfile(
        String tenantId,
        List<String> allowedModels,
        List<String> allowedTools,
        int requestsPerMinute,
        long monthlyTokenBudget) {

    public static TenantProfile of(Tenant tenant) {
        return new TenantProfile(tenant.id(), tenant.allowedModels().stream().sorted().toList(),
                tenant.allowedTools().stream().sorted().toList(), tenant.requestsPerMinute(),
                tenant.monthlyTokenBudget());
    }
}
