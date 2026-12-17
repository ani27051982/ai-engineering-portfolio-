// Payments service with a simulated card processor keyed by payment token,
// authorizing and voiding.
//
// Author: Animesh Kumar Dubey

import { randomUUID } from "node:crypto";
import { TOPICS, type AuthorizePayment, type VoidPayment } from "../contracts.js";
import type { Clock } from "../db.js";
import type { Handler } from "../messaging/consumer.js";
import type { Store } from "../store/types.js";

/**
 * Simulated card processor keyed by payment token, so demos and tests are deterministic:
 *   tok_insufficient_funds  always declines with insufficient_funds
 *   tok_suspected_fraud     always declines with suspected_fraud
 *   tok_processor_flaky     declines with processor_unavailable on attempt 1, then authorizes
 *   tok_processor_down      always declines with processor_unavailable
 *   anything else           authorizes
 */
export function simulateProcessor(token: string, attempt: number): string | null {
  switch (token) {
    case "tok_insufficient_funds":
      return "insufficient_funds";
    case "tok_suspected_fraud":
      return "suspected_fraud";
    case "tok_processor_flaky":
      return attempt === 1 ? "processor_unavailable" : null;
    case "tok_processor_down":
      return "processor_unavailable";
    default:
      return null;
  }
}

/** Payments service. Owns the authorization and attempt tables. */
export class PaymentsService {
  constructor(
    private readonly store: Store,
    private readonly clock: Clock,
  ) {}

  authorizations(orderId: string): Promise<{ id: string; amountCents: number; status: string }[]> {
    return this.store.payments.authorizations(orderId);
  }

  readonly handler: Handler = async (delivery, hc) => {
    if (delivery.type === "AuthorizePayment") {
      const cmd = delivery.payload as AuthorizePayment;
      await hc.transact(async ({ repos, emit }) => {
        const declineCode = simulateProcessor(cmd.paymentToken, cmd.attempt);
        await repos.payments.recordAttempt(cmd.orderId, cmd.attempt, declineCode ? "declined" : "authorized", declineCode);
        if (declineCode) {
          await emit({ topic: TOPICS.saga, type: "PaymentDeclined", payload: { orderId: cmd.orderId, attempt: cmd.attempt, declineCode } });
          return;
        }
        const authorizationId = `auth-${randomUUID().slice(0, 8)}`;
        await repos.payments.insertAuthorization(authorizationId, cmd.orderId, cmd.amountCents, this.clock.now());
        await emit({
          topic: TOPICS.saga,
          type: "PaymentAuthorized",
          payload: { orderId: cmd.orderId, authorizationId, amountCents: cmd.amountCents },
        });
      });
    } else if (delivery.type === "VoidPayment") {
      const cmd = delivery.payload as VoidPayment;
      await hc.transact(async ({ repos, emit }) => {
        await repos.payments.voidAuthorization(cmd.authorizationId);
        await emit({ topic: TOPICS.saga, type: "PaymentVoided", payload: { orderId: cmd.orderId, authorizationId: cmd.authorizationId } });
      });
    } else {
      throw new Error(`payments cannot handle ${delivery.type}`);
    }
  };
}
