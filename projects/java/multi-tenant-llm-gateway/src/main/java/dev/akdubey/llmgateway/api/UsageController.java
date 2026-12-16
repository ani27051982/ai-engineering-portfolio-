package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.api.dto.UsageResponse;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import dev.akdubey.llmgateway.tenant.TenantPolicyService;
import dev.akdubey.llmgateway.tenant.UsageReader;
import dev.akdubey.llmgateway.tenant.UsageTracker;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class UsageController {

    private final UsageReader usageReader;
    private final TenantPolicyService policy;

    public UsageController(UsageReader usageReader, TenantPolicyService policy) {
        this.usageReader = usageReader;
        this.policy = policy;
    }

    @GetMapping("/v1/usage")
    public UsageResponse usage(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant) {
        UsageTracker.Snapshot s = usageReader.snapshot(tenant.id());
        // Remaining tokens come from the budget that is enforced (in memory or Redis), which is
        // updated synchronously; the counters may lag slightly when they come from Postgres.
        long budgetUsed = policy.tokensUsed(tenant.id());
        return new UsageResponse(tenant.id(), s.period().toString(), s.requests(), s.cacheHits(),
                s.promptTokens(), s.completionTokens(), s.totalTokens(), s.costUsd(), tenant.monthlyTokenBudget(),
                Math.max(0, tenant.monthlyTokenBudget() - budgetUsed), tenant.requestsPerMinute());
    }
}
