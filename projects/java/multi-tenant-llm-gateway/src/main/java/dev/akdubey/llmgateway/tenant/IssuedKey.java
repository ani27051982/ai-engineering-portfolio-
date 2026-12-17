package dev.akdubey.llmgateway.tenant;

/** Returned once when a key is created; only the hash is kept.
 *
 * @author Animesh Kumar Dubey
 */
public record IssuedKey(String tenantId, String keyId, String apiKey) {
}
