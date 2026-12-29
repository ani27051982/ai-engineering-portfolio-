// Author: Animesh Kumar Dubey

/**
 * Tool schemas. Each tool has one zod schema; the JSON Schema the model sees is generated from it
 * (z.toJSONSchema), and the runtime validates the model's arguments with the same schema.
 */
import { z } from "zod";
import type { SpecialistName } from "../agents/schemas.js";
import type { ToolDefinition } from "../llm/types.js";

const orderId = z
  .string()
  .regex(/^KE-\d{4,6}$/i, "an order number looks like KE-1234")
  .transform((s) => s.toUpperCase());

export const TOOL_SCHEMAS = {
  verify_customer: z
    .object({
      email: z.string().email().max(200),
      postcode: z.string().min(3).max(12),
    })
    .strict(),
  lookup_customer: z.object({ email: z.string().email().max(200).optional() }).strict(),
  get_order: z.object({ order_id: orderId }).strict(),
  track_shipment: z.object({ order_id: orderId }).strict(),
  list_returns: z.object({ order_id: orderId.optional() }).strict(),
  create_return: z
    .object({
      order_id: orderId,
      sku: z.string().regex(/^KE-[A-Z]+-\d{3}$/),
      qty: z.number().int().min(1).max(10).default(1),
      reason: z.enum(["changed_mind", "damaged", "defective", "wrong_item", "not_as_described"]),
    })
    .strict(),
  issue_refund: z
    .object({
      order_id: orderId,
      amount_cents: z.number().int().positive().max(10_000_000),
      reason: z.enum(["return", "lost_package", "duplicate_charge", "price_adjustment", "goodwill"]),
      return_id: z
        .string()
        .regex(/^ret_[\w-]{1,60}$/, "a return id looks like ret_1014_1")
        .optional(),
      note: z.string().max(300).optional(),
    })
    .strict(),
  apply_store_credit: z
    .object({
      amount_cents: z.number().int().positive().max(10_000_000),
      reason: z.enum(["delay", "goodwill", "service_failure"]),
      order_id: orderId.optional(),
      note: z.string().max(300).optional(),
    })
    .strict(),
  search_help_center: z
    .object({
      query: z.string().min(2).max(300),
      k: z.number().int().min(1).max(8).default(4),
    })
    .strict(),
  escalate_to_human: z
    .object({
      reason: z.string().min(3).max(300),
      priority: z.enum(["normal", "high"]).default("normal"),
    })
    .strict(),
} as const;

export type ToolName = keyof typeof TOOL_SCHEMAS;
export const TOOL_NAMES = Object.keys(TOOL_SCHEMAS) as ToolName[];

const DESCRIPTIONS: Record<ToolName, string> = {
  verify_customer: "Verify the customer's identity with the email address on the account and the billing postcode.",
  lookup_customer: "The verified customer's profile, tier, store credit and recent orders. Requires verification.",
  get_order:
    "Order details: items with return eligibility, payment summary and shipment status. Requires verification.",
  track_shipment: "Carrier, tracking number, status, estimated delivery and the latest scans of an order's shipment.",
  list_returns:
    "Returns and refunds of the verified customer, optionally for one order. A received return has refund_due_cents: the amount to refund for it.",
  create_return:
    "Start a return for one item of a delivered order; emails a prepaid label. Checked by the policy checker.",
  issue_refund:
    "Refund money to the original payment method. Checked by the policy checker: refund caps per tier, refundable amount, return received, fraud flags. Over-cap refunds wait for a human approval. A return is refunded in full: for reason return, give the return_id and exactly its refund_due_cents from list_returns.",
  apply_store_credit: "Add store credit to the verified customer's account. Checked by the policy checker.",
  search_help_center: "Hybrid keyword and vector search over help centre articles and product manuals.",
  escalate_to_human: "Hand the conversation to a human agent, with a reason.",
};

export const ACCOUNT_TOOLS = new Set<ToolName>([
  "lookup_customer",
  "get_order",
  "track_shipment",
  "list_returns",
  "create_return",
  "issue_refund",
  "apply_store_credit",
]);

/** Which tools each specialist may call. A call outside the list is refused and recorded. */
export const ALLOWLISTS: Record<SpecialistName, ToolName[]> = {
  orders: [
    "verify_customer",
    "lookup_customer",
    "get_order",
    "track_shipment",
    "issue_refund",
    "apply_store_credit",
    "search_help_center",
    "escalate_to_human",
  ],
  returns: [
    "verify_customer",
    "lookup_customer",
    "get_order",
    "list_returns",
    "create_return",
    "issue_refund",
    "search_help_center",
    "escalate_to_human",
  ],
  technical: ["search_help_center", "escalate_to_human"],
  billing: [
    "verify_customer",
    "lookup_customer",
    "get_order",
    "issue_refund",
    "apply_store_credit",
    "search_help_center",
    "escalate_to_human",
  ],
};

export function toolDefinition(name: ToolName): ToolDefinition {
  const schema = z.toJSONSchema(TOOL_SCHEMAS[name], { io: "input" }) as Record<string, unknown>;
  delete schema.$schema;
  return { name, description: DESCRIPTIONS[name], parameters: schema };
}

export function toolsFor(agent: SpecialistName): ToolDefinition[] {
  return ALLOWLISTS[agent].map(toolDefinition);
}
