// Kafka codec: header names, partition keys, message encoding and validated
// record decoding.
//
// Author: Animesh Kumar Dubey

import type { Delivery, Message, MessageHeaders } from "../broker.js";
import { schemaVersion, validatePayload } from "../schemas.js";
import type { IncomingRecord, OutgoingRecord, WireHeaders } from "./client.js";

/** Kafka header names. Values are UTF-8 strings. */
export const H = {
  messageId: "message-id",
  type: "message-type",
  schemaVersion: "schema-version",
  traceparent: "traceparent",
  orderId: "order-id",
  causationId: "causation-id",
  contentType: "content-type",
  // retry topic
  attempt: "x-attempt",
  retryAt: "x-retry-at",
  lastError: "x-last-error",
  // dead-letter topic (and retry topic, for the original position)
  error: "x-error",
  attempts: "x-attempts",
  originalTopic: "x-original-topic",
  originalPartition: "x-original-partition",
  originalOffset: "x-original-offset",
  consumerGroup: "x-consumer-group",
  deadLetteredAt: "x-dead-lettered-at",
  poison: "x-poison",
} as const;

/** Partition key: the order id, so every command and reply of one order lands on one partition, in order. */
export function partitionKey(message: Pick<Message, "messageId" | "headers" | "payload">): string {
  const fromPayload = (message.payload as { orderId?: unknown } | null)?.orderId;
  return message.headers.orderId ?? (typeof fromPayload === "string" ? fromPayload : message.messageId);
}

/** Maps a message to a Kafka record: payload JSON as the value, envelope fields as headers. */
export function encodeMessage(message: Message): OutgoingRecord {
  const headers: WireHeaders = {
    [H.messageId]: message.messageId,
    [H.type]: message.type,
    [H.schemaVersion]: String(schemaVersion(message.type)),
    [H.contentType]: "application/json",
  };
  if (message.headers.traceparent) headers[H.traceparent] = message.headers.traceparent;
  if (message.headers.orderId) headers[H.orderId] = message.headers.orderId;
  if (message.headers.causationId) headers[H.causationId] = message.headers.causationId;
  return { key: partitionKey(message), value: JSON.stringify(message.payload), headers };
}

export type Decoded = { ok: true; delivery: Delivery } | { ok: false; error: string };

/**
 * Turns a consumed record back into a delivery and validates it: required headers, JSON value,
 * known type, supported schema version and the payload schema. Anything that fails is a poison
 * message: retrying it cannot help, so it goes straight to the dead-letter topic.
 */
export function decodeRecord(record: IncomingRecord, logicalTopic: string): Decoded {
  const messageId = record.headers[H.messageId];
  const type = record.headers[H.type];
  if (!messageId) return { ok: false, error: `missing ${H.messageId} header` };
  if (!type) return { ok: false, error: `missing ${H.type} header` };
  const version = Number(record.headers[H.schemaVersion] ?? "1");
  if (!Number.isInteger(version)) return { ok: false, error: `invalid ${H.schemaVersion} header` };
  let payload: unknown;
  try {
    payload = JSON.parse(record.value ?? "");
  } catch {
    return { ok: false, error: "value is not valid JSON" };
  }
  const valid = validatePayload(type, version, payload);
  if (!valid.ok) return valid;
  const headers: MessageHeaders = {};
  if (record.headers[H.traceparent]) headers.traceparent = record.headers[H.traceparent];
  headers.orderId = record.headers[H.orderId] ?? record.key ?? undefined;
  if (record.headers[H.causationId]) headers.causationId = record.headers[H.causationId];
  const attempts = Number(record.headers[H.attempt] ?? "1");
  return {
    ok: true,
    delivery: {
      deliveryId: Number(record.offset),
      messageId,
      topic: logicalTopic,
      type,
      payload,
      headers,
      attempts: Number.isInteger(attempts) && attempts > 0 ? attempts : 1,
    },
  };
}

/** Where a record originally came from: kept across retry hops so the dead letter points at the source. */
export function originHeaders(record: IncomingRecord): WireHeaders {
  return {
    [H.originalTopic]: record.headers[H.originalTopic] ?? record.topic,
    [H.originalPartition]: record.headers[H.originalPartition] ?? String(record.partition),
    [H.originalOffset]: record.headers[H.originalOffset] ?? record.offset,
  };
}

export function truncate(text: string, max = 500): string {
  return text.length <= max ? text : `${text.slice(0, max - 3)}...`;
}
