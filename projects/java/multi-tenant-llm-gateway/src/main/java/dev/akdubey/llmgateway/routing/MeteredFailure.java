package dev.akdubey.llmgateway.routing;

/** A failed provider attempt that the vendor still reported tokens for, so the tenant is charged for it.
 *
 * @author Animesh Kumar Dubey
 */
public record MeteredFailure(String provider, String providerModel, long promptTokens, long completionTokens) {
}
