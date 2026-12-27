// Kafka codec: header names, partition keys, message encoding and validated
// record decoding.
//
// Author: Animesh Kumar Dubey

import type { Delivery, Message, MessageHeaders } from "../broker.js";
import { schemaVersion, validatePayload } from "../schemas.js";
import { isStorableJson, isStorableText } from "../../text.js";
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

/** The largest value of a Postgres integer column, and the last millisecond of the year 9999. */
const MAX_INTEGER = 2_147_483_647;
const MAX_TIME = 253_402_300_799_999;

/**
 * A count or a time from a record's headers. Anyone can write a record, so a value its column cannot
 * hold (a fraction, a sign, text, too large) gives the fallback: refused by the database, the record
 * would come back for ever.
 */
function headerNumber(value: string | undefined, max: number, fallback: number): number {
  return value !== undefined && /^\d+$/.test(value) && Number(value) <= max ? Number(value) : fallback;
}

export const headerCount = (value: string | undefined, fallback: number) => headerNumber(value, MAX_INTEGER, fallback);
export const headerTime = (value: string | undefined, fallback: number) => headerNumber(value, MAX_TIME, fallback);

/** Which delivery of its message a record is: 1 on the main topic, counted up in x-attempt on the retry topic. */
export const attemptOf = (record: Pick<IncomingRecord, "headers">) => Math.max(1, headerCount(record.headers[H.attempt], 1));

/** Partition key: the order id, so every command and reply of one order lands on one partition, in order. */
export function partitionKey(message: Pick<Message, "messageId" | "headers" | "payload">): string {
  const fromPayload = (message.payload as { orderId?: unknown } | null)?.orderId;
  return message.headers.orderId ?? (typeof fromPayload === "string" ? fromPayload : message.messageId);
}

/** How a replayed dead letter differs from a message of this process: its own schema version, and a value that was not JSON. */
export interface ReplayedRecord {
  schemaVersion?: string;
  value?: string;
}

/** Maps a message to a Kafka record: payload JSON as the value, envelope fields as headers. */
export function encodeMessage(message: Message, replayed: ReplayedRecord = {}): OutgoingRecord {
  const headers: WireHeaders = {
    [H.messageId]: message.messageId,
    [H.type]: message.type,
    [H.schemaVersion]: replayed.schemaVersion ?? String(schemaVersion(message.type)),
    [H.contentType]: "application/json",
  };
  if (message.headers.traceparent) headers[H.traceparent] = message.headers.traceparent;
  if (message.headers.orderId) headers[H.orderId] = message.headers.orderId;
  if (message.headers.causationId) headers[H.causationId] = message.headers.causationId;
  return { key: partitionKey(message), value: replayed.value ?? JSON.stringify(message.payload), headers };
}

/**
 * How a dead-lettered value is stored: JSON as JSON; anything else as text, marked in the letter's
 * headers so a replay sends it back unchanged. Text the database cannot keep is stored as base64.
 */
export function storeValue(value: string): { payload: unknown; rawValue?: "text" | "base64" } {
  let payload: unknown;
  try {
    payload = JSON.parse(value);
    if (isStorableJson(payload)) return { payload };
  } catch {
    if (isStorableText(value)) return { payload: value, rawValue: "text" };
  }
  return { payload: Buffer.from(value, "utf8").toString("base64"), rawValue: "base64" };
}

/** The value a dead letter was stored from, when it was not JSON; undefined when its payload is JSON. */
export function originalValue(payload: unknown, rawValue: string | undefined): string | undefined {
  if (rawValue === "text") return String(payload);
  if (rawValue === "base64") return Buffer.from(String(payload), "base64").toString("utf8");
  return undefined;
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
  return {
    ok: true,
    delivery: {
      deliveryId: Number(record.offset),
      messageId,
      topic: logicalTopic,
      type,
      payload,
      headers,
      attempts: attemptOf(record),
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
