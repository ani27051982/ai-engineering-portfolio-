package dev.akdubey.llmgateway.tenant;

/**
 * Budget check against this process's {@link UsageTracker}. Nothing is reserved: the tracker is
 * updated by the chat pipeline once the real token count is known (the original behaviour).
 *
 * @author Animesh Kumar Dubey
 */
public class LocalTokenBudget implements TokenBudget {

    private final UsageTracker usageTracker;

    public LocalTokenBudget(UsageTracker usageTracker) {
        this.usageTracker = usageTracker;
    }

    @Override
    public Reservation reserve(Tenant tenant, long estimatedTokens) {
        long used = usageTracker.tokensUsed(tenant.id());
        if (used + estimatedTokens > tenant.monthlyTokenBudget()) {
            return null;
        }
        return new Reservation(tenant.id(), usageTracker.currentPeriod(), 0);
    }

    @Override
    public void settle(Reservation reservation, long actualTokens) {
        // UsageTracker.recordRequest already counted the tokens.
    }

    @Override
    public void release(Reservation reservation) {
        // nothing was reserved
    }

    @Override
    public long used(String tenantId) {
        return usageTracker.tokensUsed(tenantId);
    }
}
