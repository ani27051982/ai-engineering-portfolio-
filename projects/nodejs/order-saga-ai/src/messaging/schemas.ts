// Versioned zod schemas for every message type, with payload validation and
// JSON Schema export.
//
// Author: Animesh Kumar Dubey

import { z } from "zod";
import { ACTIONS, AgentOutputSchema, CATEGORIES } from "../agent/policy.js";
import { TOPICS } from "../contracts.js";

/**
 * Versioned message schemas. The zod schemas here are the source of truth; `npm run schemas`
 * writes them as JSON Schema files to schemas/<Type>.v<version>.json, and a test fails if the
 * committed files drift from the code. The Kafka transport validates every payload against these
 * on produce and on consume; the in-process SQLite queue does not, because only this code writes it.
 *
 * Evolution rule: objects are open (unknown fields are kept and ignored), so adding an optional
 * field is a compatible change within the same version. Removing or retyping a field is a new
 * version: a new schema file, the schema-version header bumped by the producer, and consumers that
 * accept both versions until the old one has drained.
 */

const id = z.string().min(1);
const cents = z.number().int().nonnegative();
const obj = z.looseObject;

const Line = obj({ sku: id, quantity: z.number().int().positive(), unitPriceCents: cents });
const Address = obj({
  name: z.string(),
  street: z.string(),
  city: z.string(),
  postalCode: z.string(),
  country: z.string(),
});
const Trigger = z.enum(["payment_declined", "stock_shortage", "address_invalid", "customer_note"]);
const Shortage = obj({
  sku: id,
  requested: z.number().int().nonnegative(),
  available: z.number().int(),
  unitPriceCents: cents,
  substitutes: z.array(obj({ sku: id, unitPriceCents: cents, available: z.number().int() })),
});
const IssueContext = obj({
  issueId: id,
  orderId: id,
  trigger: Trigger,
  order: obj({
    customerId: id,
    lines: z.array(Line.extend({ name: z.string() })),
    totalCents: cents,
    note: z.string().nullable(),
    shippingAddress: Address,
  }),
  completedSteps: z.array(z.string()),
  paymentAuthorized: z.boolean(),
  paymentRetries: z.number().int().nonnegative(),
  failure: obj({
    declineCode: z.string().optional(),
    shortages: z.array(Shortage).optional(),
    addressProblems: z.array(z.string()).optional(),
  }),
});
const GuardedDecision = obj({
  issueId: id,
  orderId: id,
  trigger: Trigger,
  proposed: AgentOutputSchema.nullable(),
  category: z.enum(CATEGORIES).nullable(),
  action: z.enum(ACTIONS),
  outcome: z.enum(["accepted", "escalated"]),
  reasons: z.array(z.string()),
  rationale: z.string(),
  confidence: z.number().min(0).max(1).nullable(),
  customerMessage: z.string(),
  substituteSku: z.string().optional(),
  refundCents: cents,
  substitutionCostCents: z.number().int(),
  provider: z.string(),
  reviewRequired: z.boolean(),
});

export interface MessageSchema {
  /** Logical topic the message type is published to. */
  topic: string;
  version: number;
  description: string;
  schema: z.ZodType;
}

const def = (topic: string, description: string, schema: z.ZodType): MessageSchema => ({ topic, version: 1, description, schema });

export const MESSAGE_SCHEMAS: Record<string, MessageSchema> = {
  // Commands from the saga
  ReserveInventory: def(TOPICS.inventory, "Reserve all lines of an order, or report the shortages.", obj({ orderId: id, lines: z.array(Line).min(1) })),
  ReleaseInventory: def(TOPICS.inventory, "Compensation: release the order's reservation.", obj({ orderId: id })),
  AuthorizePayment: def(
    TOPICS.payments,
    "Authorize the order total with the card processor.",
    obj({ orderId: id, amountCents: cents, paymentToken: id, attempt: z.number().int().positive() }),
  ),
  VoidPayment: def(TOPICS.payments, "Compensation: void a payment authorization.", obj({ orderId: id, authorizationId: id })),
  CreateShipment: def(TOPICS.shipping, "Validate the address and buy a carrier label.", obj({ orderId: id, address: Address, lines: z.array(Line) })),
  CancelShipment: def(TOPICS.shipping, "Compensation: void the order's carrier label.", obj({ orderId: id })),
  ResolveIssue: def(TOPICS.agent, "Ask the order issue agent for a guarded decision.", obj({ issueId: id, orderId: id, context: IssueContext })),
  // Replies to the saga
  InventoryReserved: def(TOPICS.saga, "All lines are reserved.", obj({ orderId: id })),
  StockShortage: def(TOPICS.saga, "Some lines could not be reserved; nothing was reserved.", obj({ orderId: id, shortages: z.array(Shortage).min(1) })),
  InventoryReleased: def(TOPICS.saga, "The reservation was released.", obj({ orderId: id })),
  PaymentAuthorized: def(TOPICS.saga, "The processor authorized the amount.", obj({ orderId: id, authorizationId: id, amountCents: cents })),
  PaymentDeclined: def(
    TOPICS.saga,
    "The processor declined the authorization.",
    obj({ orderId: id, attempt: z.number().int().positive(), declineCode: id }),
  ),
  PaymentVoided: def(TOPICS.saga, "The authorization was voided.", obj({ orderId: id, authorizationId: id })),
  ShipmentCreated: def(TOPICS.saga, "A carrier label was created.", obj({ orderId: id, shipmentId: id, trackingNumber: id })),
  ShipmentCancelled: def(TOPICS.saga, "The carrier label was voided.", obj({ orderId: id })),
  AddressRejected: def(TOPICS.saga, "The address failed validation.", obj({ orderId: id, problems: z.array(z.string()).min(1) })),
  IssueDecided: def(TOPICS.saga, "The issue agent's guarded decision, including what the model proposed.", GuardedDecision),
  ReviewResolved: def(
    TOPICS.saga,
    "A human reviewer resolved an escalated issue.",
    obj({
      issueId: id,
      orderId: id,
      reviewId: id,
      action: z.string().min(1),
      substituteSku: z.string().optional(),
      reviewer: id,
      note: z.string().optional(),
    }),
  ),
  StepDeadLettered: def(
    TOPICS.saga,
    "A command exhausted its retries or was a poison message; the saga compensates if it was still waiting for it.",
    obj({ orderId: id, commandType: z.string(), error: z.string(), messageId: z.string().optional() }),
  ),
};

export type ValidationResult = { ok: true } | { ok: false; error: string };

/** Checks a payload against the schema of its type and version. */
export function validatePayload(type: string, version: number, payload: unknown): ValidationResult {
  const entry = MESSAGE_SCHEMAS[type];
  if (!entry) return { ok: false, error: `unknown message type ${type}` };
  if (version !== entry.version) return { ok: false, error: `unsupported schema version ${version} for ${type} (supported: ${entry.version})` };
  const result = entry.schema.safeParse(payload);
  if (result.success) return { ok: true };
  const issue = result.error.issues[0]!;
  return { ok: false, error: `${type} v${version} failed schema validation at ${issue.path.join(".") || "(root)"}: ${issue.message}` };
}

export function schemaVersion(type: string): number {
  return MESSAGE_SCHEMAS[type]?.version ?? 1;
}

export function schemaFileName(type: string, version = schemaVersion(type)): string {
  return `${type}.v${version}.json`;
}

/** The JSON Schema document written to schemas/ for one message type. */
export function jsonSchemaFor(type: string): Record<string, unknown> {
  const entry = MESSAGE_SCHEMAS[type];
  if (!entry) throw new Error(`unknown message type ${type}`);
  const generated = z.toJSONSchema(entry.schema) as Record<string, unknown>;
  const { $schema, ...rest } = generated;
  return {
    $schema,
    $id: `https://example.invalid/order-saga-ai/schemas/${schemaFileName(type, entry.version)}`,
    title: type,
    description: entry.description,
    "x-topic": entry.topic,
    "x-schema-version": entry.version,
    ...rest,
  };
}
