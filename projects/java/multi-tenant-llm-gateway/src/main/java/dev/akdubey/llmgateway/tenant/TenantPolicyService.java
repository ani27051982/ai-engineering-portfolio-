package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.api.error.ForbiddenException;
import dev.akdubey.llmgateway.api.error.RateLimitedException;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Collection;
import org.springframework.stereotype.Service;

/**
 * Enforces per-tenant policy before any provider is called:
 * model allow-list (403), tool allow-list (403), request rate (429) and
 * monthly token budget (429). The rate limiter and the budget are in memory
 * by default and shared across replicas in Redis with the redis profile.
 *
 * @author Animesh Kumar Dubey
 */
@Service
public class TenantPolicyService {

    private final Clock clock;
    private final RateLimiter rateLimiter;
    private final TokenBudget tokenBudget;

    public TenantPolicyService(Clock clock, RateLimiter rateLimiter, TokenBudget tokenBudget) {
        this.clock = clock;
        this.rateLimiter = rateLimiter;
        this.tokenBudget = tokenBudget;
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
        long retryAfter = rateLimiter.tryAcquire(tenant);
        if (retryAfter > 0) {
            throw new RateLimitedException("rate_limited",
                    "Tenant '" + tenant.id() + "' exceeded " + tenant.requestsPerMinute() + " requests per minute",
                    retryAfter);
        }
    }

    /**
     * Reserves the estimated prompt tokens, or rejects the request when the tokens already used
     * this month plus the estimate would exceed the budget.
     */
    public TokenBudget.Reservation reserveTokens(Tenant tenant, long estimatedPromptTokens) {
        TokenBudget.Reservation reservation = tokenBudget.reserve(tenant, estimatedPromptTokens);
        if (reservation == null) {
            throw new RateLimitedException("token_budget_exceeded",
                    "Tenant '" + tenant.id() + "' exhausted its monthly token budget of " + tenant.monthlyTokenBudget(),
                    secondsUntilNextMonth());
        }
        return reservation;
    }

    public void settleTokens(TokenBudget.Reservation reservation, long actualTokens) {
        tokenBudget.settle(reservation, actualTokens);
    }

    public void releaseTokens(TokenBudget.Reservation reservation) {
        tokenBudget.release(reservation);
    }

    public long tokensUsed(String tenantId) {
        return tokenBudget.used(tenantId);
    }

    private long secondsUntilNextMonth() {
        ZonedDateTime now = ZonedDateTime.now(clock.withZone(ZoneOffset.UTC));
        ZonedDateTime next = now.withDayOfMonth(1).toLocalDate().plusMonths(1).atStartOfDay(ZoneOffset.UTC);
        return Math.max(1, Duration.between(now, next).toSeconds());
    }
}
