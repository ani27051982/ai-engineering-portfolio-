package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.api.dto.UsageResponse;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import dev.akdubey.llmgateway.tenant.UsageTracker;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class UsageController {

    private final UsageTracker usageTracker;

    public UsageController(UsageTracker usageTracker) {
        this.usageTracker = usageTracker;
    }

    @GetMapping("/v1/usage")
    public UsageResponse usage(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant) {
        UsageTracker.Snapshot s = usageTracker.snapshot(tenant.id());
        return new UsageResponse(tenant.id(), s.period().toString(), s.requests(), s.cacheHits(),
                s.promptTokens(), s.completionTokens(), s.totalTokens(), tenant.monthlyTokenBudget(),
                Math.max(0, tenant.monthlyTokenBudget() - s.totalTokens()), tenant.requestsPerMinute());
    }
}
