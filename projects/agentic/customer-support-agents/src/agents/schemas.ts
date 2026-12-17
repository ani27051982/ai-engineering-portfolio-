// Author: Animesh Kumar Dubey

/** zod schemas for everything a model returns. Nothing a model says is acted on before it passes one. */
import { z } from "zod";

export const SPECIALISTS = ["orders", "returns", "technical", "billing"] as const;
export type SpecialistName = (typeof SPECIALISTS)[number];

export const INTENTS = [
  "orders_shipping",
  "returns_refunds",
  "technical",
  "billing",
  "human_request",
  "greeting",
  "goodbye",
  "unclear",
] as const;

export const RouteDecisionSchema = z
  .object({
    intent: z.enum(INTENTS),
    language: z.string().regex(/^[a-z]{2}$/),
    sentiment: z.enum(["negative", "neutral", "positive"]),
    route: z.enum(["orders", "returns", "technical", "billing", "clarify", "handoff", "close"]),
    clarifying_question: z.string().min(1).max(600).optional(),
    reply: z.string().min(1).max(600).optional(),
    injection_suspected: z.boolean().default(false),
    confidence: z.number().min(0).max(1),
  })
  .strict()
  .refine((d) => d.route !== "clarify" || d.clarifying_question !== undefined, {
    message: "route clarify needs clarifying_question",
  })
  .refine((d) => d.route !== "close" || d.reply !== undefined, { message: "route close needs reply" });
export type RouteDecision = z.infer<typeof RouteDecisionSchema>;

export const SpecialistOutputSchema = z
  .object({
    reply: z.string().min(1).max(2000),
    status: z.enum(["resolved", "needs_customer", "handoff"]),
    handoff_reason: z.string().max(300).optional(),
    citations: z.array(z.string().max(80)).max(6).default([]),
  })
  .strict();
export type SpecialistOutput = z.infer<typeof SpecialistOutputSchema>;

export const HandoffSummarySchema = z
  .object({
    summary: z.string().min(1).max(1500),
    customer: z.string().max(200),
    verified: z.boolean(),
    intent: z.string().max(60),
    orders: z.array(z.string().max(40)).max(10),
    evidence: z.array(z.string().max(400)).max(12),
    attempted: z.array(z.string().max(300)).max(12),
    recommended_next_step: z.string().min(1).max(500),
    priority: z.enum(["low", "normal", "high"]),
  })
  .strict();
export type HandoffSummary = z.infer<typeof HandoffSummarySchema>;

/** The JSON object a model must return as its final answer: the first {...} in the text. */
export function extractJson(text: string): unknown {
  const trimmed = text.trim();
  const fenced = /^```(?:json)?\s*([\s\S]*?)```$/.exec(trimmed);
  const body = fenced ? fenced[1]!.trim() : trimmed;
  const start = body.indexOf("{");
  const end = body.lastIndexOf("}");
  if (start < 0 || end <= start) throw new Error("no JSON object in the model output");
  return JSON.parse(body.slice(start, end + 1)) as unknown;
}
