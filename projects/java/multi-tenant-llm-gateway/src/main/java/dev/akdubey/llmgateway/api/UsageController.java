package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.api.dto.TenantProfile;
import dev.akdubey.llmgateway.api.dto.UsageBreakdownResponse;
import dev.akdubey.llmgateway.api.dto.UsageResponse;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import dev.akdubey.llmgateway.tenant.TenantPolicyService;
import dev.akdubey.llmgateway.tenant.UsageReader;
import dev.akdubey.llmgateway.tenant.UsageTracker;
import dev.akdubey.llmgateway.usage.InMemoryUsageLedger;
import dev.akdubey.llmgateway.usage.UsageLedgerReader;
import dev.akdubey.llmgateway.usage.UsageRecord;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Endpoints for the calling tenant's profile, usage summary, breakdown and
 * recent records.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class UsageController {

    private final UsageReader usageReader;
    private final TenantPolicyService policy;
    private final UsageLedgerReader ledger;
    private final InMemoryUsageLedger localLedger;

    public UsageController(UsageReader usageReader, TenantPolicyService policy, UsageLedgerReader ledger,
                           InMemoryUsageLedger localLedger) {
        this.usageReader = usageReader;
        this.policy = policy;
        this.ledger = ledger;
        this.localLedger = localLedger;
    }

    /** The caller's own policy: allowed models and tools, rate limit and budget. */
    @GetMapping("/v1/tenant")
    public TenantProfile tenant(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant) {
        return TenantProfile.of(tenant);
    }

    /** The caller's most recent billable requests, newest first (with Postgres, as far as the pipeline has written). */
    @GetMapping("/v1/usage/records")
    public List<UsageRecord> records(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
                                     @RequestParam(defaultValue = "50") int limit) {
        return ledger.recent(tenant.id(), Math.clamp(limit, 1, 1000));
    }

    /** The caller's month-to-date usage grouped by logical model, provider and provider model. */
    @GetMapping("/v1/usage/breakdown")
    public UsageBreakdownResponse breakdown(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant) {
        var period = localLedger.currentPeriod();
        return new UsageBreakdownResponse(tenant.id(), period.toString(), ledger.breakdown(tenant.id(), period));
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
