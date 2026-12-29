// Author: Animesh Kumar Dubey

/**
 * Server side of the asynchronous ticket flow.
 *
 * create_incident_ticket (dry_run false, Kafka mode) publishes an `incident.requested` command and
 * returns a request id. Unlike tool-call events, this send is awaited: the command is the request
 * itself, so the tool only answers "queued" once the broker acknowledged it (acks=all).
 *
 * The status that get_ticket_request reports is a read model built from Kafka: this process reads
 * the command topic (queued) and the outcome topic (created or failed) with its own consumer group,
 * from the beginning, so a restarted server rebuilds it. It keeps 10,000 requests in memory; with
 * Postgres any other is looked up in ticket_requests.
 */
import { randomUUID } from 'node:crypto';
import type { Metrics } from '../metrics.js';
import type { IncomingMessage } from '../kafka/types.js';
import type { KafkaTopics } from '../kafka/config.js';
import { ToolError } from '../tools/types.js';
import { withTimeout, type SharedProducer } from './publisher.js';
import {
  decodeMessage,
  encodeMessage,
  HEADER,
  incidentEventSchema,
  incidentRequestedSchema,
  PoisonMessageError,
  type IncidentEvent,
  type IncidentRequested,
} from './schemas.js';

export const REQUEST_STATUSES = ['publish_failed', 'queued', 'created', 'failed'] as const;
export type RequestStatus = (typeof REQUEST_STATUSES)[number];

export interface TicketRequestView {
  request_id: string;
  status: RequestStatus;
  service: string;
  severity: string;
  title: string;
  requested_by: string;
  requested_at: string;
  ticket_id: string | null;
  error: string | null;
  updated_at: string;
}

export interface TicketDraft {
  service: IncidentRequested['service'];
  severity: IncidentRequested['severity'];
  title: string;
  description: string;
  created_by: string;
}

/** What tools see: submit a request, read one back. */
export interface IncidentRequests {
  submit(draft: TicketDraft): Promise<IncidentRequested>;
  get(requestId: string): TicketRequestView | undefined | Promise<TicketRequestView | undefined>;
}

// A request that failed can still be created later (the dead-lettered command is sent again after the
// tracker was repaired), but a created ticket never becomes a failure.
const RANK: Record<RequestStatus, number> = { publish_failed: 0, queued: 1, failed: 2, created: 3 };
const MAX_VIEWS = 10_000;

/**
 * Request id to status. Status only moves forward, whatever order the two topics arrive in. When there
 * are too many, the oldest request with an outcome goes first: an open one is known nowhere else.
 */
export class TicketRequestStore {
  private readonly open = new Map<string, TicketRequestView>();
  private readonly done = new Map<string, TicketRequestView>();

  constructor(
    private readonly clock: () => Date = () => new Date(),
    private readonly maxViews = MAX_VIEWS,
  ) {}

  get(id: string): TicketRequestView | undefined {
    return this.done.get(id) ?? this.open.get(id);
  }

  get size(): number {
    return this.open.size + this.done.size;
  }

  countByStatus(): Record<RequestStatus, number> {
    const out = { publish_failed: 0, queued: 0, created: 0, failed: 0 };
    for (const v of [...this.open.values(), ...this.done.values()]) out[v.status] += 1;
    return out;
  }

  private upsert(id: string, status: RequestStatus, base: Omit<TicketRequestView, 'status' | 'updated_at' | 'ticket_id' | 'error'>, extra: Partial<TicketRequestView> = {}): void {
    const cur = this.get(id);
    if (cur && RANK[cur.status] > RANK[status]) return;
    if (cur && RANK[cur.status] === RANK[status] && cur.status !== 'publish_failed') return;
    const isDone = status === 'created' || status === 'failed';
    if (isDone) this.open.delete(id);
    (isDone ? this.done : this.open).set(id, {
      ...base,
      ticket_id: cur?.ticket_id ?? null,
      error: null,
      ...extra,
      status,
      updated_at: this.clock().toISOString(),
    });
    if (this.size <= this.maxViews) return;
    const from = this.done.size > 0 ? this.done : this.open;
    from.delete(from.keys().next().value!);
  }

  private static base(cmd: IncidentRequested) {
    return {
      request_id: cmd.request_id,
      service: cmd.service,
      severity: cmd.severity,
      title: cmd.title,
      requested_by: cmd.requested_by,
      requested_at: cmd.requested_at,
    };
  }

  recordPublishFailed(cmd: IncidentRequested, error: string): void {
    this.upsert(cmd.request_id, 'publish_failed', TicketRequestStore.base(cmd), { error });
  }

  recordQueued(cmd: IncidentRequested): void {
    this.upsert(cmd.request_id, 'queued', TicketRequestStore.base(cmd));
  }

  applyEvent(event: IncidentEvent): void {
    const cur = this.get(event.request_id);
    if (event.event_type === 'incident.created') {
      this.upsert(
        event.request_id,
        'created',
        {
          request_id: event.request_id,
          service: event.service,
          severity: event.severity,
          title: event.title,
          requested_by: event.created_by,
          requested_at: cur?.requested_at ?? event.created_at,
        },
        { ticket_id: event.ticket_id },
      );
    } else {
      this.upsert(
        event.request_id,
        'failed',
        {
          request_id: event.request_id,
          service: event.service,
          severity: cur?.severity ?? 'unknown',
          title: cur?.title ?? '',
          requested_by: event.requested_by,
          requested_at: cur?.requested_at ?? event.failed_at,
        },
        { error: event.error },
      );
    }
  }
}

export class IncidentRequestQueue implements IncidentRequests {
  constructor(
    private readonly producer: SharedProducer,
    private readonly topics: KafkaTopics,
    readonly store: TicketRequestStore,
    private readonly metrics: Metrics,
    private readonly timeoutMs: number,
    private readonly clock: () => Date = () => new Date(),
    /** Where outcomes are kept for good (ticket_requests in Postgres), for ids no longer in memory. */
    private readonly lookup?: (requestId: string) => Promise<TicketRequestView | undefined>,
  ) {}

  get(requestId: string): TicketRequestView | undefined | Promise<TicketRequestView | undefined> {
    return this.store.get(requestId) ?? this.lookup?.(requestId);
  }

  async submit(draft: TicketDraft): Promise<IncidentRequested> {
    const cmd: IncidentRequested = {
      schema_version: 1,
      event_type: 'incident.requested',
      request_id: `req-${randomUUID()}`,
      requested_at: this.clock().toISOString(),
      requested_by: draft.created_by,
      service: draft.service,
      severity: draft.severity,
      title: draft.title,
      description: draft.description,
    };
    // Keyed by service: commands for one service are handled in order by one worker.
    const message = encodeMessage(incidentRequestedSchema, cmd, cmd.service, {
      [HEADER.clientId]: cmd.requested_by,
      [HEADER.requestId]: cmd.request_id,
    });
    try {
      await withTimeout(this.producer.send(this.topics.incidentCommands, [message]), this.timeoutMs, 'incident command send');
    } catch (err) {
      const reason = err instanceof Error ? err.message : String(err);
      this.store.recordPublishFailed(cmd, reason);
      this.metrics.inc('mcp_ticket_requests_total', 'Ticket requests submitted to Kafka, by result', { result: 'publish_failed' });
      throw new ToolError(
        'queue_unavailable',
        `The incident queue did not accept request ${cmd.request_id} (${reason}). It may still arrive; check get_ticket_request before retrying.`,
        { request_id: cmd.request_id },
      );
    }
    this.store.recordQueued(cmd);
    this.metrics.inc('mcp_ticket_requests_total', 'Ticket requests submitted to Kafka, by result', { result: 'queued' });
    return cmd;
  }

  /** Read-model handler for the status consumer. Bad records are skipped: the worker dead-letters them. */
  async handleStatusMessage(message: IncomingMessage): Promise<void> {
    try {
      if (message.topic === this.topics.incidentCommands) {
        this.store.recordQueued(decodeMessage(incidentRequestedSchema, message));
      } else if (message.topic === this.topics.incidentEvents) {
        this.store.applyEvent(decodeMessage(incidentEventSchema, message));
      }
    } catch (err) {
      if (!(err instanceof PoisonMessageError)) throw err;
      this.metrics.inc('mcp_ticket_status_skipped_total', 'Unreadable records skipped by the ticket status read model', { reason: err.reason });
    }
  }
}
