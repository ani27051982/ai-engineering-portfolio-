// What an operator may see of a dead-lettered payload: ids, amounts and codes,
// never payment tokens, addresses or free text.
//
// Author: Animesh Kumar Dubey

/**
 * An allowlist, not a blocklist: a poison payload can hold anything, so a value is shown only when
 * its field is known to carry no personal data. Every other value is replaced, its field name stays.
 */
const VISIBLE = new Set([
  "orderId", "issueId", "reviewId", "authorizationId", "shipmentId", "trackingNumber", "messageId", "customerId",
  "sku", "quantity", "requested", "available", "unitPriceCents", "amountCents", "totalCents", "refundCents", "substitutionCostCents",
  "attempt", "declineCode", "problems", "addressProblems", "commandType", "error",
  "trigger", "category", "action", "outcome", "reasons", "confidence", "provider", "reviewRequired",
  "substituteSku", "substitute_sku", "completedSteps", "paymentAuthorized", "paymentRetries",
]);

export const HIDDEN = "[hidden]";

/** The payload with every value of a field outside the allowlist replaced by "[hidden]". */
export function redactPayload(value: unknown, field = ""): unknown {
  if (value === null || value === undefined) return value;
  if (Array.isArray(value)) return value.map((v) => redactPayload(v, field));
  if (typeof value === "object") return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, redactPayload(v, k)]));
  return VISIBLE.has(field) ? value : HIDDEN;
}
