// Author: Animesh Kumar Dubey

/**
 * Kafka message schemas. The zod schemas are the source; schemas/*.json are generated from them
 * (npm run schemas, and `npm run schemas -- --check` in CI). Every event is validated when it is
 * produced and again when it is consumed.
 */
import { z } from "zod";

const iso = z.string().datetime({ offset: true });

export const MessageReceivedV1 = z
  .object({
    event_type: z.literal("support.message.received"),
    schema_version: z.literal(1),
    event_id: z.string().min(1),
    conversation_id: z.string().min(1),
    message_id: z.string().min(1),
    turn: z.number().int().min(1),
    channel: z.string().max(20),
    received_at: iso,
  })
  .strict();

export const ActionExecutedV1 = z
  .object({
    event_type: z.literal("support.action.executed"),
    schema_version: z.literal(1),
    event_id: z.string().min(1),
    conversation_id: z.string().min(1),
    action_id: z.string().min(1),
    tool: z.enum(["create_return", "issue_refund", "apply_store_credit"]),
    agent: z.string(),
    amount_cents: z.number().int().nonnegative().optional(),
    idempotency_key: z.string(),
    approved_by: z.string().optional(),
    executed_at: iso,
  })
  .strict();

export const ConversationResolvedV1 = z
  .object({
    event_type: z.literal("support.conversation.resolved"),
    schema_version: z.literal(1),
    event_id: z.string().min(1),
    conversation_id: z.string().min(1),
    status: z.enum(["resolved", "handed_off"]),
    intent: z.string().optional(),
    turns: z.number().int().min(0),
    actions_executed: z.number().int().min(0),
    resolved_at: iso,
  })
  .strict();

export const EVENT_SCHEMAS = {
  "message.received": MessageReceivedV1,
  "action.executed": ActionExecutedV1,
  "conversation.resolved": ConversationResolvedV1,
} as const;

export type TopicName = keyof typeof EVENT_SCHEMAS;
export type MessageReceived = z.infer<typeof MessageReceivedV1>;
export type ActionExecuted = z.infer<typeof ActionExecutedV1>;
export type ConversationResolved = z.infer<typeof ConversationResolvedV1>;

export const DLT_SUFFIX = ".dlt";

export function topicName(prefix: string, name: TopicName): string {
  return `${prefix}${name}`;
}

/** Every topic this project uses, with partitions: the three event topics and the dead-letter topic. */
export function allTopics(prefix: string, partitions: number): { topic: string; numPartitions: number }[] {
  return [
    { topic: topicName(prefix, "message.received"), numPartitions: partitions },
    { topic: `${topicName(prefix, "message.received")}${DLT_SUFFIX}`, numPartitions: 1 },
    { topic: topicName(prefix, "action.executed"), numPartitions: partitions },
    { topic: topicName(prefix, "conversation.resolved"), numPartitions: partitions },
  ];
}
