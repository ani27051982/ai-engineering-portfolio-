// Author: Animesh Kumar Dubey

/** The typed conversation state shared by every agent, and the per-turn state that is checkpointed. */
import { z } from "zod";
import { HandoffSummarySchema, RouteDecisionSchema, SpecialistOutputSchema, SPECIALISTS } from "./schemas.js";

export const CONVERSATION_STATUSES = [
  "open",
  "awaiting_customer",
  "awaiting_approval",
  "handed_off",
  "resolved",
] as const;
export type ConversationStatus = (typeof CONVERSATION_STATUSES)[number];

export const ConversationStateSchema = z.object({
  status: z.enum(CONVERSATION_STATUSES),
  turn: z.number().int().min(0),
  customer: z.object({
    verified: z.boolean(),
    customerId: z.string().optional(),
    name: z.string().optional(),
    email: z.string().optional(),
    tier: z.enum(["standard", "plus", "vip"]).optional(),
  }),
  verificationAttempts: z.number().int().min(0),
  language: z.string(),
  sentiment: z.enum(["negative", "neutral", "positive"]),
  intent: z.string().optional(),
  activeAgent: z.enum(SPECIALISTS).optional(),
  injectionSuspected: z.boolean(),
  actionsExecuted: z.number().int().min(0),
  goodwillCentsGiven: z.number().int().min(0),
  pendingApprovalId: z.string().optional(),
  handoff: HandoffSummarySchema.optional(),
  lastOutcome: z.enum(["resolved", "needs_customer", "handoff", "awaiting_approval"]).optional(),
});
export type ConversationState = z.infer<typeof ConversationStateSchema>;

export function initialState(): ConversationState {
  return {
    status: "open",
    turn: 0,
    customer: { verified: false },
    verificationAttempts: 0,
    language: "en",
    sentiment: "neutral",
    injectionSuspected: false,
    actionsExecuted: 0,
    goodwillCentsGiven: 0,
  };
}

const ToolCallSchema = z.object({ id: z.string(), name: z.string(), arguments: z.unknown() });
const ChatMessageSchema = z.union([
  z.object({ role: z.literal("user"), content: z.string() }),
  z.object({
    role: z.literal("assistant"),
    content: z.string().optional(),
    toolCalls: z.array(ToolCallSchema).optional(),
  }),
  z.object({ role: z.literal("tool"), toolCallId: z.string(), name: z.string(), content: z.string() }),
]);

export const TURN_NODES = ["route", "specialist", "tools", "handoff", "respond", "done"] as const;
export type TurnNode = (typeof TURN_NODES)[number];

/** Everything needed to continue a turn from its last checkpoint after a crash. */
export const TurnStateSchema = z.object({
  turn: z.number().int().min(1),
  messageId: z.string(),
  node: z.enum(TURN_NODES),
  route: RouteDecisionSchema.optional(),
  agent: z.enum(SPECIALISTS).optional(),
  scratch: z.array(ChatMessageSchema),
  pendingCalls: z.array(ToolCallSchema),
  steps: z.number().int().min(0),
  toolCalls: z.number().int().min(0),
  tokens: z.number().int().min(0),
  /** Invalid final answers of the specialist; the supervisor and the handoff agent count their own. */
  invalidOutputs: z.number().int().min(0),
  output: SpecialistOutputSchema.optional(),
  reply: z.string().optional(),
  replyAgent: z.string().optional(),
  handoffReason: z.string().optional(),
  approvalRequested: z.boolean().default(false),
  approvalId: z.string().optional(),
});
export type TurnState = z.infer<typeof TurnStateSchema>;

export function newTurn(turn: number, messageId: string): TurnState {
  return {
    turn,
    messageId,
    node: "route",
    scratch: [],
    pendingCalls: [],
    steps: 0,
    toolCalls: 0,
    tokens: 0,
    invalidOutputs: 0,
    approvalRequested: false,
  };
}
