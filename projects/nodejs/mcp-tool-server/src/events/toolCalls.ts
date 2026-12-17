// Author: Animesh Kumar Dubey

/** Publishes every audit entry as a `tool.called` event, keyed by client id. */
import { randomUUID } from 'node:crypto';
import type { AuditEntry, ClientLink } from '../audit.js';
import type { Metrics } from '../metrics.js';
import type { BufferedPublisher } from './publisher.js';
import { encodeMessage, HEADER, SchemaError, toolCalledSchema, type ToolCalledEvent } from './schemas.js';

export interface ToolCallSink {
  /** Must never throw and never wait: it runs inside every tool call. */
  toolCalled(entry: AuditEntry, link: ClientLink, requestId: string): void;
}

export function toolCalledEvent(entry: AuditEntry, link: ClientLink, requestId: string, eventId: string = randomUUID()): ToolCalledEvent {
  return {
    schema_version: 1,
    event_type: 'tool.called',
    event_id: eventId,
    request_id: requestId,
    entry: entry as unknown as ToolCalledEvent['entry'],
    client_chain: { client_seq: link.clientSeq, client_prev_hash: link.clientPrevHash },
  };
}

export class KafkaToolCallSink implements ToolCallSink {
  constructor(
    private readonly publisher: BufferedPublisher,
    private readonly topic: string,
    private readonly metrics: Metrics,
  ) {}

  toolCalled(entry: AuditEntry, link: ClientLink, requestId: string): void {
    try {
      const event = toolCalledEvent(entry, link, requestId);
      // Keyed by client id: all of one client's events land on one partition in order, which is
      // what lets the verifier check each client's chain from a single partition.
      const message = encodeMessage(toolCalledSchema, event, entry.client_id, {
        [HEADER.clientId]: entry.client_id,
        [HEADER.requestId]: requestId,
      });
      this.publisher.enqueue(this.topic, message);
    } catch (err) {
      if (!(err instanceof SchemaError)) console.warn('tool.called event not built:', err);
      this.publisher.drop('invalid');
      this.metrics.inc('mcp_kafka_schema_rejections_total', 'Events rejected by schema validation before sending', { event_type: 'tool.called' });
    }
  }
}
