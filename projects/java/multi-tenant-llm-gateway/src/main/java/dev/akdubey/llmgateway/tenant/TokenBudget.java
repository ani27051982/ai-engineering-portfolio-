package dev.akdubey.llmgateway.tenant;

import java.time.YearMonth;

/**
 * Monthly token budget per tenant. A request reserves its estimated prompt tokens before the
 * provider is called, then settles the reservation with the real total (or releases it on
 * failure). A request that is settled in a later month than it was reserved in is charged to the
 * month it finished in, like its ledger row.
 *
 * @author Animesh Kumar Dubey
 */
public interface TokenBudget {

    /** @return a reservation, or {@code null} when the budget would be exceeded */
    Reservation reserve(Tenant tenant, long estimatedTokens);

    void settle(Reservation reservation, long actualTokens);

    void release(Reservation reservation);

    /** Tokens counted against the budget in the current month. */
    long used(String tenantId);

    /** @param id names the reservation in a counter shared by replicas; null when the counter is in this process */
    record Reservation(String tenantId, YearMonth period, long reservedTokens, String id) {
    }

    /** Source of a shared counter's starting value: tokens already used this month. */
    interface Seed {
        long tokensUsed(String tenantId, YearMonth period);
    }
}
