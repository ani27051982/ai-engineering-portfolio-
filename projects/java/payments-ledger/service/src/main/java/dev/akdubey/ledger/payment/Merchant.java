package dev.akdubey.ledger.payment;

import java.time.Instant;

/**
 * A merchant and its pricing: {@code feeBps} basis points of each capture plus {@code feeFixed} minor units.
 *
 * @author Animesh Kumar Dubey
 */
public record Merchant(String id, String name, int feeBps, long feeFixed, Instant createdAt) {
}
