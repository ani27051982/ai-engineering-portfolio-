package dev.akdubey.llmgateway.tenant;

import java.time.YearMonth;

/**
 * Monthly token budget per tenant. A request reserves its estimated prompt tokens before the
 * provider is called, then settles the reservation with the real total (or releases it on
 * failure).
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

    record Reservation(String tenantId, YearMonth period, long reservedTokens) {
    }
}
