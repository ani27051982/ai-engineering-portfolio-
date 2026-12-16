import { randomUUID } from "node:crypto";
import { TOPICS, type AuthorizePayment, type VoidPayment } from "../contracts.js";
import type { Clock, Db } from "../db.js";
import type { Handler } from "../messaging/consumer.js";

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

/** Payments service. Owns pay_authorizations and pay_attempts. */
export class PaymentsService {
  constructor(
    private readonly db: Db,
    private readonly clock: Clock,
  ) {}

  authorizations(orderId: string): { id: string; amountCents: number; status: string }[] {
    return this.db
      .prepare(`SELECT id, amount_cents, status FROM pay_authorizations WHERE order_id = ? ORDER BY created_at, id`)
      .all(orderId)
      .map((r) => ({ id: String(r.id), amountCents: Number(r.amount_cents), status: String(r.status) }));
  }

  readonly handler: Handler = (delivery, hc) => {
    if (delivery.type === "AuthorizePayment") {
      const cmd = delivery.payload as AuthorizePayment;
      hc.transact((tx) => {
        const declineCode = simulateProcessor(cmd.paymentToken, cmd.attempt);
        this.db
          .prepare(`INSERT INTO pay_attempts (order_id, attempt, outcome, decline_code) VALUES (?, ?, ?, ?)`)
          .run(cmd.orderId, cmd.attempt, declineCode ? "declined" : "authorized", declineCode);
        if (declineCode) {
          tx.emit({ topic: TOPICS.saga, type: "PaymentDeclined", payload: { orderId: cmd.orderId, attempt: cmd.attempt, declineCode } });
          return;
        }
        const authorizationId = `auth-${randomUUID().slice(0, 8)}`;
        this.db
          .prepare(`INSERT INTO pay_authorizations (id, order_id, amount_cents, status, created_at) VALUES (?, ?, ?, 'authorized', ?)`)
          .run(authorizationId, cmd.orderId, cmd.amountCents, this.clock.now());
        tx.emit({
          topic: TOPICS.saga,
          type: "PaymentAuthorized",
          payload: { orderId: cmd.orderId, authorizationId, amountCents: cmd.amountCents },
        });
      });
    } else if (delivery.type === "VoidPayment") {
      const cmd = delivery.payload as VoidPayment;
      hc.transact((tx) => {
        this.db.prepare(`UPDATE pay_authorizations SET status = 'voided' WHERE id = ?`).run(cmd.authorizationId);
        tx.emit({ topic: TOPICS.saga, type: "PaymentVoided", payload: { orderId: cmd.orderId, authorizationId: cmd.authorizationId } });
      });
    } else {
      throw new Error(`payments cannot handle ${delivery.type}`);
    }
  };
}
