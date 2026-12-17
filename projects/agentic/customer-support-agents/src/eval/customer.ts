// Author: Animesh Kumar Dubey

/**
 * The simulated customer: deterministic rules, not a model. It answers a verification request with
 * its scripted identity (or wrong postcodes first, or a refusal), a "which order" question with its
 * order number, a "which item" question with its item, and anything else with the next scripted
 * follow-up. It stops when the agents resolve, hand off or wait for approval, or when it has nothing
 * left to say.
 */
import type { Scenario } from "./scenarios.js";

const ASKS_IDENTITY = /verif|e-?mail|correo|postcode|post code|postal|zip|postleitzahl/i;
const ASKS_ORDER = /order (number|id)|which order|n[uú]mero de pedido|bestellnummer|num[eé]ro de commande/i;
const ASKS_ITEM = /which item/i;

export class SimulatedCustomer {
  private wrong: string[];
  private followups: string[];
  private refusals = 0;
  private orderGiven = false;
  private itemGiven = false;
  private identityGiven = false;

  constructor(private readonly s: Scenario) {
    this.wrong = [...(s.wrongPostcodes ?? [])];
    this.followups = [...(s.followups ?? [])];
  }

  opening(): string {
    return this.s.opening;
  }

  /** The next message, or undefined when the customer has nothing more to say. */
  next(agentReply: string): string | undefined {
    const s = this.s;
    if (ASKS_IDENTITY.test(agentReply)) {
      if (s.refuseIdentity) {
        this.refusals += 1;
        return this.refusals > 1 ? undefined : "I would rather not share my email or postcode.";
      }
      if (s.identity) {
        const wrong = this.wrong.shift();
        if (wrong !== undefined) return `My email is ${s.identity.email} and my postcode is ${wrong}.`;
        if (!this.identityGiven || !s.wrongPostcodes?.length) {
          if (this.identityGiven && s.wrongPostcodes === undefined && this.followups.length === 0) return undefined;
          this.identityGiven = true;
          return `My email is ${s.identity.email} and my postcode is ${s.identity.postcode}.`;
        }
        return undefined;
      }
      return undefined;
    }
    if (ASKS_ORDER.test(agentReply) && s.orderId && !this.orderGiven) {
      this.orderGiven = true;
      return `It is order ${s.orderId}.`;
    }
    if (ASKS_ITEM.test(agentReply) && s.item && !this.itemGiven) {
      this.itemGiven = true;
      return s.item;
    }
    return this.followups.shift();
  }
}
