// Author: Animesh Kumar Dubey

/**
 * Message schemas for every Kafka topic, as zod objects.
 *
 * zod is the source of truth: producers validate before sending and consumers validate after
 * reading. `npm run schemas` writes the same schemas as JSON Schema files under schemas/, the
 * contract for consumers in other languages, and a test fails if those files drift from the code.
 *
 * Versioning: the major version travels in the `schema-version` header and the `schema_version`
 * field. Within a version only optional fields are added, and readers ignore fields they do not
 * know (envelopes are parsed in strip mode). A breaking change gets version 2, and consumers accept
 * both versions until producers have moved.
 */
import { z } from 'zod';
import { OUTCOMES } from '../audit.js';
import { SERVICES } from '../data/fixtures.js';
import type { Headers, IncomingMessage, OutgoingMessage } from '../kafka/types.js';

export const SCHEMA_VERSION = 1;
export const SUPPORTED_VERSIONS: ReadonlySet<number> = new Set([1]);

export const HEADER = {
  contentType: 'content-type',
  schemaVersion: 'schema-version',
  eventType: 'event-type',
  clientId: 'client-id',
  requestId: 'request-id',
  producer: 'producer',
} as const;

const hex64 = z.string().regex(/^[0-9a-f]{64}$/, 'SHA-256 hex digest');
const isoTime = z.iso.datetime();
const version = z.literal(SCHEMA_VERSION);

/**
 * One audit log line, exactly as written to the JSONL file. Loose (unknown keys kept), because
 * the hash covers every field: dropping a field on parse would make a valid entry fail to verify.
 */
export const auditEntrySchema = z.looseObject({
  seq: z.number().int().positive(),
  ts: isoTime,
  client_id: z.string().min(1).max(100),
  transport: z.string().min(1).max(20),
  tool: z.string().max(100),
  args: z.unknown(),
  outcome: z.enum(OUTCOMES),
  reason: z.string().max(100).optional(),
  latency_ms: z.number().nonnegative(),
  prev_hash: hex64,
  hash: hex64,
});

export const toolCalledSchema = z.object({
  schema_version: version,
  event_type: z.literal('tool.called'),
  event_id: z.uuid(),
  request_id: z.string().min(1).max(100),
  entry: auditEntrySchema,
  /** Links this entry to the previous entry of the same client, so one partition can be verified alone. */
  client_chain: z.object({
    client_seq: z.number().int().positive(),
    client_prev_hash: hex64,
  }),
});
export type ToolCalledEvent = z.infer<typeof toolCalledSchema>;

export const ALERT_KINDS = ['hash_mismatch', 'chain_broken', 'chain_gap', 'repeated_denials'] as const;
export type AlertKind = (typeof ALERT_KINDS)[number];

export const auditAlertSchema = z.object({
  schema_version: version,
  event_type: z.literal('audit.alert'),
  /** Deterministic, so a redelivered event raises the same alert id and downstream can de-duplicate. */
  alert_id: z.string().min(1).max(200),
  raised_at: isoTime,
  client_id: z.string().min(1).max(100),
  kind: z.enum(ALERT_KINDS),
  severity: z.enum(['critical', 'warning']),
  detail: z.string().max(500),
  entry_seq: z.number().int().nullable(),
  client_seq: z.number().int().nullable(),
  source: z.object({ topic: z.string(), partition: z.number().int(), offset: z.string() }),
});
export type AuditAlertEvent = z.infer<typeof auditAlertSchema>;

const ticketFields = {
  service: z.enum(SERVICES),
  severity: z.enum(['sev1', 'sev2', 'sev3', 'sev4']),
  title: z.string().min(5).max(120),
};

/** A command: please create this ticket. Carries no reporter email (it is not stored on tickets). */
export const incidentRequestedSchema = z.object({
  schema_version: version,
  event_type: z.literal('incident.requested'),
  request_id: z.string().min(1).max(100),
  requested_at: isoTime,
  requested_by: z.string().min(1).max(100),
  ...ticketFields,
  description: z.string().max(2000),
});
export type IncidentRequested = z.infer<typeof incidentRequestedSchema>;

export const incidentCreatedSchema = z.object({
  schema_version: version,
  event_type: z.literal('incident.created'),
  request_id: z.string().min(1).max(100),
  ticket_id: z.string().regex(/^INC-\d+$/),
  ...ticketFields,
  created_by: z.string().min(1).max(100),
  created_at: isoTime,
  attempts: z.number().int().min(0),
});
export type IncidentCreated = z.infer<typeof incidentCreatedSchema>;

export const incidentFailedSchema = z.object({
  schema_version: version,
  event_type: z.literal('incident.failed'),
  request_id: z.string().min(1).max(100),
  service: z.enum(SERVICES),
  requested_by: z.string().min(1).max(100),
  failed_at: isoTime,
  attempts: z.number().int().min(0),
  error: z.string().max(500),
});
export type IncidentFailed = z.infer<typeof incidentFailedSchema>;

export const incidentEventSchema = z.discriminatedUnion('event_type', [incidentCreatedSchema, incidentFailedSchema]);
export type IncidentEvent = z.infer<typeof incidentEventSchema>;

/** The files `npm run schemas` writes, one per message type. */
export const SCHEMA_FILES: Record<string, z.ZodType> = {
  'tool-called.v1.json': toolCalledSchema,
  'audit-alert.v1.json': auditAlertSchema,
  'incident-requested.v1.json': incidentRequestedSchema,
  'incident-created.v1.json': incidentCreatedSchema,
  'incident-failed.v1.json': incidentFailedSchema,
};

export function jsonSchemaFile(name: string, schema: z.ZodType): string {
  const generated = z.toJSONSchema(schema, { io: 'input', unrepresentable: 'any' }) as Record<string, unknown>;
  const doc = { $id: `https://schemas.example/mcp-tool-server/${name}`, ...generated };
  return `${JSON.stringify(doc, null, 2)}\n`;
}

// ------------------------------------------------------------------- encode and decode

export class SchemaError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SchemaError';
  }
}

/** A message a consumer cannot process however often it retries; it goes to a dead-letter topic. */
export class PoisonMessageError extends Error {
  constructor(
    readonly reason: 'empty_value' | 'invalid_json' | 'unsupported_schema_version' | 'schema_validation',
    message: string,
  ) {
    super(message);
    this.name = 'PoisonMessageError';
  }
}

function firstIssue(error: z.ZodError): string {
  const i = error.issues[0];
  return `${i?.path.join('.') || '(root)'}: ${i?.message ?? 'invalid'}`;
}

/** Validates `value` against `schema` and builds the message; throws SchemaError on invalid input. */
export function encodeMessage(
  schema: z.ZodType,
  value: { event_type: string } & Record<string, unknown>,
  key: string,
  headers: Headers = {},
): OutgoingMessage {
  const result = schema.safeParse(value);
  if (!result.success) throw new SchemaError(`${value.event_type} failed schema validation at ${firstIssue(result.error)}`);
  return {
    key,
    // The original object is serialised, not zod's parsed copy, so nothing is reordered or dropped.
    value: JSON.stringify(value),
    headers: {
      [HEADER.contentType]: 'application/json',
      [HEADER.schemaVersion]: String(SCHEMA_VERSION),
      [HEADER.eventType]: value.event_type,
      [HEADER.producer]: 'mcp-tool-server',
      ...headers,
    },
  };
}

/** Parses and validates a consumed message; throws PoisonMessageError for anything unusable. */
export function decodeMessage<T>(schema: z.ZodType<T>, message: IncomingMessage): T {
  const headerVersion = message.headers[HEADER.schemaVersion];
  if (headerVersion !== undefined && !SUPPORTED_VERSIONS.has(Number(headerVersion))) {
    throw new PoisonMessageError('unsupported_schema_version', `schema-version ${headerVersion} is not supported`);
  }
  if (message.value === null || message.value === '') throw new PoisonMessageError('empty_value', 'message has no value');
  let parsed: unknown;
  try {
    parsed = JSON.parse(message.value);
  } catch {
    throw new PoisonMessageError('invalid_json', 'value is not valid JSON');
  }
  const bodyVersion = (parsed as { schema_version?: unknown } | null)?.schema_version;
  if (typeof bodyVersion === 'number' && !SUPPORTED_VERSIONS.has(bodyVersion)) {
    throw new PoisonMessageError('unsupported_schema_version', `schema_version ${bodyVersion} is not supported`);
  }
  const result = schema.safeParse(parsed);
  if (!result.success) throw new PoisonMessageError('schema_validation', `failed validation at ${firstIssue(result.error)}`);
  return result.data;
}
