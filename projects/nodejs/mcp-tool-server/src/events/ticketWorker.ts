// Author: Animesh Kumar Dubey

/**
 * The ticket worker: consumer group mcp-ticket-worker on the incident command topic.
 *
 * For each `incident.requested` command it creates the ticket in the (synthetic) tracker and
 * publishes `incident.created`. It is idempotent by request id: a redelivered command, for example
 * after a crash between creating the ticket and committing the offset, finds the existing ticket
 * and republishes its `incident.created` instead of opening a second ticket. Tracker failures are
 * retried with exponential backoff; after the last attempt the command goes to the dead-letter
 * topic and an `incident.failed` event tells the requester. Unreadable commands go straight to the
 * dead-letter topic. While the tracker's database is down nothing is used up and nothing is
 * dead-lettered: the command is not committed and comes back.
 */
import { closeSync, existsSync, fstatSync, mkdirSync, openSync } from 'node:fs';
import { dirname } from 'node:path';
import { appendWhole, readRange, setTailAside } from '../jsonl.js';
import type { KafkaTopics } from '../kafka/config.js';
import type { ConsumerClient, IncomingMessage } from '../kafka/types.js';
import type { Metrics } from '../metrics.js';
import type { RequestDedupe } from '../redis/dedupe.js';
import { deadLetter, startConsumer, withRetries } from './consumer.js';
import type { SharedProducer } from './publisher.js';
import {
  decodeMessage,
  encodeMessage,
  HEADER,
  incidentCreatedSchema,
  incidentFailedSchema,
  incidentRequestedSchema,
  PoisonMessageError,
  type IncidentCreated,
  type IncidentFailed,
  type IncidentRequested,
} from './schemas.js';

export interface TrackedTicket {
  id: string;
  request_id: string;
  service: string;
  severity: string;
  title: string;
  description: string;
  created_by: string;
  created_at: string;
}

type MaybePromise<T> = T | Promise<T>;

/** The tracker cannot answer right now, which says nothing about the command. */
export class StoreUnavailableError extends Error {
  override name = 'StoreUnavailableError';
}

/** The tracker the worker writes to: a JSON Lines file (default) or Postgres (src/db/tickets.ts). */
export interface TicketTracker {
  findByRequest(requestId: string): MaybePromise<TrackedTicket | undefined>;
  /** Creates the ticket, or returns the existing one for this request id. Throws StoreUnavailableError in an outage. */
  create(cmd: IncidentRequested): MaybePromise<TrackedTicket>;
  /** Records a request that failed after every attempt (Postgres keeps it in ticket_requests). */
  recordFailed?(cmd: IncidentRequested, attempts: number, error: string): MaybePromise<void>;
}

/**
 * The synthetic incident tracker the worker writes to: one JSON line per ticket, so the request-id
 * index survives a worker restart. `failServices` makes creation fail for those services, to
 * demonstrate retries and dead-lettering.
 */
export class FileTicketTracker implements TicketTracker {
  private readonly byRequest = new Map<string, TrackedTicket>();
  private next = 3001;

  constructor(
    readonly path: string,
    private readonly failServices: ReadonlySet<string> = new Set(),
    private readonly clock: () => Date = () => new Date(),
  ) {
    mkdirSync(dirname(path), { recursive: true });
    if (existsSync(path)) this.load();
  }

  private load(): void {
    this.withFile((fd) => {
      const text = readRange(fd, 0, fstatSync(fd).size);
      const end = text.lastIndexOf(10) + 1; // after the last complete line
      for (const line of text.subarray(0, end).toString('utf8').split('\n')) {
        if (!line.trim()) continue;
        const t = JSON.parse(line) as TrackedTicket;
        this.byRequest.set(t.request_id, t);
        this.next = Math.max(this.next, Number(t.id.slice(4)) + 1);
      }
      // Half a line is a ticket whose write a crash cut off. Its command was not committed, so it comes back.
      if (end < text.length) console.warn(`tickets file ${this.path}: unfinished last line moved to ${setTailAside(fd, this.path, end)}`);
    });
  }

  private withFile(fn: (fd: number) => void): void {
    const fd = openSync(this.path, 'a+', 0o600);
    try {
      fn(fd);
    } finally {
      closeSync(fd);
    }
  }

  get size(): number {
    return this.byRequest.size;
  }

  findByRequest(requestId: string): TrackedTicket | undefined {
    return this.byRequest.get(requestId);
  }

  create(cmd: IncidentRequested): TrackedTicket {
    if (this.failServices.has(cmd.service)) throw new Error(`tracker rejected the ticket for ${cmd.service} (fault injection)`);
    const ticket: TrackedTicket = {
      id: `INC-${this.next}`,
      request_id: cmd.request_id,
      service: cmd.service,
      severity: cmd.severity,
      title: cmd.title,
      description: cmd.description,
      created_by: cmd.requested_by,
      created_at: this.clock().toISOString(),
    };
    this.withFile((fd) => appendWhole(fd, `${JSON.stringify(ticket)}\n`));
    this.next += 1;
    this.byRequest.set(ticket.request_id, ticket);
    return ticket;
  }
}

export interface TicketWorkerDeps {
  consumer: ConsumerClient;
  producer: SharedProducer;
  tracker: TicketTracker;
  topics: KafkaTopics;
  group: string;
  metrics: Metrics;
  maxAttempts: number;
  backoffBaseMs: number;
  /** Redis fast path for request ids already handled (optional; the tracker stays the authority). */
  dedupe?: RequestDedupe;
  /** Called when the consumer stopped for good; the process should exit so that it is started again. */
  onStopped?: (err: Error) => void;
  sleep?: (ms: number) => Promise<void>;
  clock?: () => Date;
}

const RESULT_HELP = 'incident.requested commands handled by the ticket worker, by result';

export class TicketWorker {
  private readonly clock: () => Date;

  constructor(private readonly deps: TicketWorkerDeps) {
    this.clock = deps.clock ?? (() => new Date());
    for (const result of ['created', 'duplicate', 'failed', 'dead_lettered']) deps.metrics.inc('mcp_ticket_worker_commands_total', RESULT_HELP, { result }, 0);
  }

  start(): Promise<void> {
    return startConsumer({
      consumer: this.deps.consumer,
      group: this.deps.group,
      topics: [this.deps.topics.incidentCommands],
      fromBeginning: true,
      metrics: this.deps.metrics,
      handle: (m) => this.handle(m),
      ...(this.deps.onStopped ? { onStopped: this.deps.onStopped } : {}),
    });
  }

  async handle(message: IncomingMessage): Promise<void> {
    const { tracker, producer, topics, metrics, group } = this.deps;
    let cmd: IncidentRequested;
    try {
      cmd = decodeMessage(incidentRequestedSchema, message);
    } catch (err) {
      if (!(err instanceof PoisonMessageError)) throw err;
      await deadLetter(producer, topics.incidentCommandsDlq, message, { group, reason: err.reason, error: err.message, attempts: 1, at: this.clock() });
      metrics.inc('mcp_ticket_worker_commands_total', RESULT_HELP, { result: 'dead_lettered' });
      return;
    }

    const { dedupe } = this.deps;
    const cached = await dedupe?.lookup(cmd.request_id);
    const existing = cached ?? (await tracker.findByRequest(cmd.request_id));
    if (existing) {
      // Redelivered or duplicated command: the ticket exists. Publish its outcome again in case the
      // first publish was lost, but never create a second ticket.
      if (!cached) await dedupe?.remember(existing);
      await this.publishCreated(cmd, existing, 0);
      metrics.inc('mcp_ticket_worker_commands_total', RESULT_HELP, { result: 'duplicate' });
      metrics.inc('mcp_ticket_worker_dedupe_total', 'Duplicate commands by where they were recognised', { source: cached ? 'redis' : 'tracker' });
      return;
    }

    const created = await withRetries(() => tracker.create(cmd), {
      attempts: this.deps.maxAttempts,
      baseMs: this.deps.backoffBaseMs,
      giveUp: (err) => err instanceof StoreUnavailableError,
      ...(this.deps.sleep ? { sleep: this.deps.sleep } : {}),
    });
    if (created.ok) {
      await dedupe?.remember(created.value);
      await this.publishCreated(cmd, created.value, created.attempts);
      metrics.inc('mcp_ticket_worker_commands_total', RESULT_HELP, { result: 'created' });
      return;
    }

    // Record the failure first: if that throws, nothing was dead-lettered yet and the command comes back.
    await tracker.recordFailed?.(cmd, created.attempts, created.error.message.slice(0, 500));
    await deadLetter(producer, topics.incidentCommandsDlq, message, {
      group,
      reason: 'processing_failed',
      error: created.error.message,
      attempts: created.attempts,
      at: this.clock(),
    });
    const failed: IncidentFailed = {
      schema_version: 1,
      event_type: 'incident.failed',
      request_id: cmd.request_id,
      service: cmd.service,
      requested_by: cmd.requested_by,
      failed_at: this.clock().toISOString(),
      attempts: created.attempts,
      error: created.error.message.slice(0, 500),
    };
    await producer.send(topics.incidentEvents, [this.encode(incidentFailedSchema, failed, cmd)]);
    metrics.inc('mcp_ticket_worker_commands_total', RESULT_HELP, { result: 'failed' });
  }

  private async publishCreated(cmd: IncidentRequested, ticket: TrackedTicket, attempts: number): Promise<void> {
    const event: IncidentCreated = {
      schema_version: 1,
      event_type: 'incident.created',
      request_id: cmd.request_id,
      ticket_id: ticket.id,
      service: cmd.service,
      severity: cmd.severity,
      title: cmd.title,
      created_by: ticket.created_by,
      created_at: ticket.created_at,
      attempts,
    };
    // A failed publish throws: the command is not committed and comes back, and the
    // duplicate path above publishes the outcome then.
    await this.deps.producer.send(this.deps.topics.incidentEvents, [this.encode(incidentCreatedSchema, event, cmd)]);
  }

  private encode(schema: typeof incidentCreatedSchema | typeof incidentFailedSchema, event: IncidentCreated | IncidentFailed, cmd: IncidentRequested) {
    return encodeMessage(schema, event, cmd.service, { [HEADER.clientId]: cmd.requested_by, [HEADER.requestId]: cmd.request_id });
  }
}
