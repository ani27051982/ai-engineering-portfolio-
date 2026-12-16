package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.api.error.ForbiddenException;
import dev.akdubey.llmgateway.api.error.RateLimitedException;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Service;

/**
 * Enforces per-tenant policy before any provider is called:
 * model allow-list (403), tool allow-list (403), request rate (429) and
 * monthly token budget (429).
 */
@Service
public class TenantPolicyService {

    private final Clock clock;
    private final UsageTracker usageTracker;
    private final ConcurrentHashMap<String, TokenBucket> buckets = new ConcurrentHashMap<>();

    public TenantPolicyService(Clock clock, UsageTracker usageTracker) {
        this.clock = clock;
        this.usageTracker = usageTracker;
    }

    public void checkModel(Tenant tenant, String model) {
        if (!tenant.allowsModel(model)) {
            throw new ForbiddenException("model_not_allowed",
                    "Tenant '" + tenant.id() + "' is not allowed to use model '" + model + "'");
        }
    }

    public void checkTools(Tenant tenant, Collection<String> tools) {
        for (String tool : tools) {
            if (!tenant.allowsTool(tool)) {
                throw new ForbiddenException("tool_not_allowed",
                        "Tenant '" + tenant.id() + "' is not allowed to use tool '" + tool + "'");
            }
        }
    }

    public void checkRateLimit(Tenant tenant) {
        TokenBucket bucket = buckets.computeIfAbsent(tenant.id(),
                id -> new TokenBucket(tenant.requestsPerMinute(), System::nanoTime));
        long retryAfter = bucket.tryAcquire();
        if (retryAfter > 0) {
            throw new RateLimitedException("rate_limited",
                    "Tenant '" + tenant.id() + "' exceeded " + tenant.requestsPerMinute() + " requests per minute",
                    retryAfter);
        }
    }

    /**
     * Rejects the request when the tokens already used this month plus the
     * estimated prompt would exceed the budget.
     */
    public void checkTokenBudget(Tenant tenant, long estimatedPromptTokens) {
        long used = usageTracker.tokensUsed(tenant.id());
        if (used + estimatedPromptTokens > tenant.monthlyTokenBudget()) {
            throw new RateLimitedException("token_budget_exceeded",
                    "Tenant '" + tenant.id() + "' exhausted its monthly token budget of " + tenant.monthlyTokenBudget(),
                    secondsUntilNextMonth());
        }
    }

    private long secondsUntilNextMonth() {
        ZonedDateTime now = ZonedDateTime.now(clock.withZone(ZoneOffset.UTC));
        ZonedDateTime next = now.withDayOfMonth(1).toLocalDate().plusMonths(1).atStartOfDay(ZoneOffset.UTC);
        return Math.max(1, Duration.between(now, next).toSeconds());
    }
}
