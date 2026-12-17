// Author: Animesh Kumar Dubey

/**
 * The audit verifier: a separate consumer (group mcp-audit-verifier) that reads `tool.called`
 * events and checks, per client, that the stream from Kafka is the same hash chain as the file.
 *
 * Per event it recomputes the entry hash (catches an edited event), follows the client's own chain
 * through client_seq and client_prev_hash (catches a missing, inserted or forked event), counts
 * calls per client and outcome, and watches for one client collecting many denials or rate limits
 * in a short time. Problems become `audit.alert` events. Redelivered events are recognised by
 * client_seq and skipped, so at-least-once delivery does not double-count or re-alert.
 */
import { existsSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { entryHash, GENESIS_HASH, OUTCOMES, type Outcome } from '../audit.js';
import type { KafkaTopics } from '../kafka/config.js';
import type { ConsumerClient, IncomingMessage } from '../kafka/types.js';
import type { Metrics } from '../metrics.js';
import { deadLetter, startConsumer, withRetries } from './consumer.js';
import type { SharedProducer } from './publisher.js';
import {
  auditAlertSchema,
  decodeMessage,
  encodeMessage,
  HEADER,
  PoisonMessageError,
  toolCalledSchema,
  type AlertKind,
  type AuditAlertEvent,
  type ToolCalledEvent,
} from './schemas.js';

export interface ClientState {
  client_seq: number;
  hash: string;
  entry_seq: number;
}

/** What one verified event changes: the client's chain head and one usage count. */
export interface StateChange {
  client: string;
  state: ClientState;
  outcome: Outcome;
}

/**
 * Durable verifier state: a JSON file (VERIFIER_STATE_FILE) or Postgres (DATABASE_URL). `record` is
 * called before the change is applied in memory and before the offset is committed; if it throws,
 * the event is handled again and nothing was counted twice.
 */
export interface VerifierStateStore {
  load(): Promise<VerifierSnapshot | undefined>;
  record(change: StateChange, current: VerifierSnapshot): Promise<void>;
}

/** The snapshot after a change, without touching the verifier (used by the file store). */
export function withChange(s: VerifierSnapshot, change: StateChange): VerifierSnapshot {
  const usage = { ...(s.usage[change.client] ?? {}) };
  usage[change.outcome] = (usage[change.outcome] ?? 0) + 1;
  return { clients: { ...s.clients, [change.client]: change.state }, usage: { ...s.usage, [change.client]: usage } };
}

export class FileVerifierState implements VerifierStateStore {
  constructor(readonly path: string) {}

  async load(): Promise<VerifierSnapshot | undefined> {
    return existsSync(this.path) ? (JSON.parse(readFileSync(this.path, 'utf8')) as VerifierSnapshot) : undefined;
  }

  async record(change: StateChange, current: VerifierSnapshot): Promise<void> {
    writeFileSync(`${this.path}.tmp`, JSON.stringify(withChange(current, change)));
    renameSync(`${this.path}.tmp`, this.path);
  }
}

export interface VerifierSnapshot {
  clients: Record<string, ClientState>;
  usage: Record<string, Partial<Record<Outcome, number>>>;
}

export type VerdictResult = 'verified' | 'anchored' | 'duplicate' | 'alerted';

export interface Verdict {
  result: VerdictResult;
  alerts: AuditAlertEvent[];
  /** The state change apply() makes; absent for duplicates. */
  change?: StateChange;
  /** Applies the verdict to the verifier state. Call it only after the alerts were published. */
  apply(): void;
}

export interface VerifierOptions {
  /** Denied or rate-limited calls from one client within the window that raise an alert. */
  denialThreshold: number;
  denialWindowMs: number;
  clock?: () => Date;
}

const DENIAL_OUTCOMES: ReadonlySet<Outcome> = new Set(['denied', 'rate_limited']);

export class AuditChainVerifier {
  private readonly clients = new Map<string, ClientState>();
  private readonly usage = new Map<string, Map<Outcome, number>>();
  private readonly denials = new Map<string, number[]>();
  private readonly lastDenialAlert = new Map<string, number>();
  private readonly clock: () => Date;

  constructor(private readonly opts: VerifierOptions) {
    this.clock = opts.clock ?? (() => new Date());
  }

  /** Checks one event against the state without changing it. */
  check(event: ToolCalledEvent, source: { topic: string; partition: number; offset: string }): Verdict {
    const { entry } = event;
    const client = entry.client_id;
    const cs = event.client_chain.client_seq;
    const st = this.clients.get(client);
    const alerts: AuditAlertEvent[] = [];
    const alert = (kind: AlertKind, severity: 'critical' | 'warning', detail: string): void => {
      alerts.push({
        schema_version: 1,
        event_type: 'audit.alert',
        alert_id: `${kind}:${client}:${cs}`,
        raised_at: this.clock().toISOString(),
        client_id: client,
        kind,
        severity,
        detail,
        entry_seq: entry.seq,
        client_seq: cs,
        source,
      });
    };

    // Redelivery: at-least-once delivery means an event can arrive again. Same position, same hash.
    if (st && cs <= st.client_seq) {
      if (cs < st.client_seq || entry.hash === st.hash) return { result: 'duplicate', alerts: [], apply: () => undefined };
      alert('chain_broken', 'critical', `two different entries claim client_seq ${cs}`);
      return { result: 'alerted', alerts, apply: () => undefined };
    }

    const { hash, ...rest } = entry;
    if (entryHash(rest) !== hash) alert('hash_mismatch', 'critical', `entry seq ${entry.seq}: hash does not match the entry contents`);

    let anchored = false;
    if (!st) {
      if (cs === 1 && event.client_chain.client_prev_hash !== GENESIS_HASH) {
        alert('chain_broken', 'critical', 'first entry of the client does not link to the genesis hash');
      } else if (cs > 1) {
        anchored = true; // first event this verifier sees for the client; later events are checked against it
      }
    } else if (cs > st.client_seq + 1) {
      alert('chain_gap', 'warning', `${cs - st.client_seq - 1} event(s) missing between client_seq ${st.client_seq} and ${cs}`);
    } else if (event.client_chain.client_prev_hash !== st.hash) {
      alert('chain_broken', 'critical', `client_prev_hash does not match the hash of client_seq ${st.client_seq}`);
    } else if (entry.seq <= st.entry_seq) {
      alert('chain_broken', 'critical', `entry seq ${entry.seq} is not after the previous seq ${st.entry_seq}`);
    }

    // Suspicious pattern: many denials or rate limits from one client, by event time.
    const at = Date.parse(entry.ts);
    let window: number[] | undefined;
    if (DENIAL_OUTCOMES.has(entry.outcome)) {
      window = [...(this.denials.get(client) ?? []), at].filter((t) => at - t < this.opts.denialWindowMs);
      const last = this.lastDenialAlert.get(client);
      if (window.length >= this.opts.denialThreshold && (last === undefined || at - last >= this.opts.denialWindowMs)) {
        alert(
          'repeated_denials',
          'warning',
          `${window.length} denied or rate-limited calls within ${this.opts.denialWindowMs / 1000} s (latest: ${entry.tool}, ${entry.outcome})`,
        );
      }
    }

    const raisedDenial = alerts.some((a) => a.kind === 'repeated_denials');
    return {
      result: alerts.length > 0 ? 'alerted' : anchored ? 'anchored' : 'verified',
      alerts,
      change: { client, state: { client_seq: cs, hash, entry_seq: entry.seq }, outcome: entry.outcome },
      apply: () => {
        this.clients.set(client, { client_seq: cs, hash, entry_seq: entry.seq });
        const u = this.usage.get(client) ?? new Map<Outcome, number>();
        u.set(entry.outcome, (u.get(entry.outcome) ?? 0) + 1);
        this.usage.set(client, u);
        if (window) this.denials.set(client, window);
        if (raisedDenial) this.lastDenialAlert.set(client, at);
      },
    };
  }

  usageFor(client: string): Partial<Record<Outcome, number>> {
    return Object.fromEntries(this.usage.get(client) ?? []);
  }

  snapshot(): VerifierSnapshot {
    return {
      clients: Object.fromEntries(this.clients),
      usage: Object.fromEntries([...this.usage].map(([c, m]) => [c, Object.fromEntries(m)])),
    };
  }

  restore(s: VerifierSnapshot): void {
    for (const [c, st] of Object.entries(s.clients)) this.clients.set(c, st);
    for (const [c, u] of Object.entries(s.usage)) {
      this.usage.set(c, new Map(Object.entries(u).filter(([o]) => (OUTCOMES as readonly string[]).includes(o)) as [Outcome, number][]));
    }
  }
}

export interface VerifierServiceDeps {
  consumer: ConsumerClient;
  producer: SharedProducer;
  topics: KafkaTopics;
  group: string;
  metrics: Metrics;
  verifier: AuditChainVerifier;
  /** Optional JSON file; written after each event and before the offset is committed. */
  stateFile?: string;
  /** Durable state in another store (Postgres); takes precedence over stateFile. */
  stateStore?: VerifierStateStore;
  clock?: () => Date;
  retry?: { attempts: number; baseMs: number; sleep?: (ms: number) => Promise<void> };
}

export class AuditVerifierService {
  private readonly clock: () => Date;
  private readonly store: VerifierStateStore | undefined;
  private loaded = false;

  constructor(private readonly deps: VerifierServiceDeps) {
    this.clock = deps.clock ?? (() => new Date());
    this.store = deps.stateStore ?? (deps.stateFile ? new FileVerifierState(deps.stateFile) : undefined);
    // The file is read here, synchronously, as before; other stores are loaded in start().
    if (!deps.stateStore && deps.stateFile && existsSync(deps.stateFile)) {
      deps.verifier.restore(JSON.parse(readFileSync(deps.stateFile, 'utf8')) as VerifierSnapshot);
      this.loaded = true;
    }
    for (const result of ['verified', 'anchored', 'duplicate', 'alerted', 'dead_lettered']) {
      deps.metrics.inc('mcp_verifier_events_total', 'tool.called events by verification result', { result }, 0);
    }
  }

  async start(): Promise<void> {
    if (!this.loaded && this.store) {
      const snapshot = await this.store.load();
      if (snapshot) this.deps.verifier.restore(snapshot);
      this.loaded = true;
    }
    return startConsumer({
      consumer: this.deps.consumer,
      group: this.deps.group,
      topics: [this.deps.topics.toolCalls],
      fromBeginning: true,
      metrics: this.deps.metrics,
      handle: (m) => this.handle(m),
    });
  }

  async handle(message: IncomingMessage): Promise<void> {
    const { metrics, verifier, producer, topics } = this.deps;
    let event: ToolCalledEvent;
    try {
      event = decodeMessage(toolCalledSchema, message);
      if (message.key !== event.entry.client_id) {
        throw new PoisonMessageError('schema_validation', `key ${String(message.key)} does not match entry.client_id ${event.entry.client_id}`);
      }
    } catch (err) {
      if (!(err instanceof PoisonMessageError)) throw err;
      await deadLetter(producer, topics.toolCallsDlq, message, { group: this.deps.group, reason: err.reason, error: err.message, attempts: 1, at: this.clock() });
      metrics.inc('mcp_verifier_events_total', 'tool.called events by verification result', { result: 'dead_lettered' });
      return;
    }

    const verdict = verifier.check(event, { topic: message.topic, partition: message.partition, offset: message.offset });
    if (verdict.alerts.length > 0) {
      const messages = verdict.alerts.map((a) =>
        encodeMessage(auditAlertSchema, a, a.client_id, { [HEADER.clientId]: a.client_id, [HEADER.requestId]: event.request_id }),
      );
      const retry = this.deps.retry ?? { attempts: 3, baseMs: 200 };
      const sent = await withRetries(() => producer.send(topics.alerts, messages), retry);
      // Not published: throw, so the offset is not committed and the event is checked again.
      if (!sent.ok) throw new Error(`could not publish ${messages.length} alert(s): ${sent.error.message}`);
      for (const a of verdict.alerts) metrics.inc('mcp_verifier_alerts_total', 'audit.alert events raised, by kind', { kind: a.kind });
    }
    if (verdict.change && this.store) await this.store.record(verdict.change, verifier.snapshot());
    verdict.apply();
    if (verdict.result !== 'duplicate') {
      metrics.inc('mcp_verifier_client_calls_total', 'Verified tool calls per client and outcome', {
        client: event.entry.client_id,
        outcome: event.entry.outcome,
      });
    }
    metrics.inc('mcp_verifier_events_total', 'tool.called events by verification result', { result: verdict.result });
  }
}
