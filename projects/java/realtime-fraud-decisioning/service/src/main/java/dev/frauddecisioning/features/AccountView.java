package dev.frauddecisioning.features;

import java.time.Instant;

/**
 * Read only view of what the feature store holds for an account, for the admin API.
 *
 * @author Animesh Kumar Dubey
 */
public record AccountView(
        String accountId,
        int transactionsRetained,
        double amountRetained,
        String lastDeviceId,
        String lastCountry,
        Instant lastSeen) {
}
