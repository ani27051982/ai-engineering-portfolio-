// Author: Animesh Kumar Dubey

/**
 * The audit verifier: a separate consumer (group mcp-audit-verifier) that reads `tool.called`
 * events and checks, per client, that the stream from Kafka is the same hash chain as the file.
 *
 * Per event it recomputes the entry hash (catches an edited event), follows the client's own chain
 * through client_seq and client_prev_hash (catches a missing, inserted or forked event), counts
 * calls per client and outcome, and watches for one client collecting many denials or rate limits
 * in a short time. Problems become `audit.alert` events. Redelivered events are recognised by
 * client_seq and hash and skipped, so at-least-once delivery does not double-count or re-alert.
 *
 * Each server replica publishes its own events, so one client's events can reach the topic slightly
 * out of order. An event that is ahead is held until the missing ones arrive; only when they have not
 * come after a while is it a gap. The offset stays before the oldest held event, so a crash loses none.
 */
import { existsSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { entryHash, GENESIS_HASH, OUTCOMES, type Outcome } from '../audit.js';
import type { KafkaTopics } from '../kafka/config.js';
import { isDataError } from '../db/errors.js';
import { nextOffset, type ConsumerClient, type IncomingMessage } from '../kafka/types.js';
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
  /** The event arrived after its gap was reported: it is counted, and the head stays where it is. */
  late?: true;
}

/**
 * Durable verifier state: a JSON file (VERIFIER_STATE_FILE) or Postgres (DATABASE_URL). `record` is
 * called before the change is applied in memory and before the offset is committed; if it throws,
 * the event is handled again and nothing was counted twice.
 */
export interface VerifierStateStore {
  load(): Promise<VerifierSnapshot | undefined>;
  record(change: StateChange, current: VerifierSnapshot): Promise<void>;
  /** One client's state as stored now, when other processes of the group write it too. */
  loadClient?(client: string): Promise<{ state: ClientState; usage: Partial<Record<Outcome, number>> } | undefined>;
}

/** The snapshot after a change, without touching the verifier (used by the file store). */
export function withChange(s: VerifierSnapshot, change: StateChange): VerifierSnapshot {
  const usage = { ...(s.usage[change.client] ?? {}) };
  usage[change.outcome] = (usage[change.outcome] ?? 0) + 1;
  const clients = change.late ? s.clients : { ...s.clients, [change.client]: change.state };
  return { clients, usage: { ...s.usage, [change.client]: usage } };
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

export type VerdictResult = 'verified' | 'anchored' | 'late' | 'duplicate' | 'alerted';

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
/** How many of a client's newest positions are remembered to compare late and repeated events with. */
const REMEMBERED = 1_000;

/** What is known about a client's positions behind its head. In memory only. */
interface History {
  /** Hash per client_seq: of the event seen there or, not seen yet, the one the next event links to. */
  hashes: Map<number, { hash: string; seen: boolean }>;
  /** Positions that never arrived, inclusive. */
  gaps: { from: number; to: number }[];
}

export class AuditChainVerifier {
  private readonly clients = new Map<string, ClientState>();
  private readonly usage = new Map<string, Map<Outcome, number>>();
  private readonly denials = new Map<string, number[]>();
  private readonly lastDenialAlert = new Map<string, number>();
  private readonly history = new Map<string, History>();
  private readonly clock: () => Date;

  constructor(private readonly opts: VerifierOptions) {
    this.clock = opts.clock ?? (() => new Date());
  }

  /** The last position verified for a client, 0 when none is known. */
  position(client: string): number {
    return this.clients.get(client)?.client_seq ?? 0;
  }

  /** True when the event is the next one of its client and links to the last one. */
  follows(event: ToolCalledEvent): boolean {
    const st = this.clients.get(event.entry.client_id);
    return st !== undefined && event.client_chain.client_seq === st.client_seq + 1 && event.client_chain.client_prev_hash === st.hash;
  }

  /** Takes over a client's state from the store when another process of the group has moved it on. */
  adopt(client: string, stored: { state: ClientState; usage: Partial<Record<Outcome, number>> }): void {
    if (stored.state.client_seq <= this.position(client)) return;
    this.restore({ clients: { [client]: stored.state }, usage: { [client]: stored.usage } });
    this.remember(client, stored.state.client_seq, stored.state.hash, true);
  }

  private remember(client: string, seq: number, hash: string, seen: boolean): void {
    const h = this.history.get(client) ?? { hashes: new Map(), gaps: [] };
    this.history.set(client, h);
    if (seen || !h.hashes.has(seq)) h.hashes.set(seq, { hash, seen });
    if (h.hashes.size > REMEMBERED) h.hashes.delete(h.hashes.keys().next().value!);
  }

  private inGap(client: string, seq: number): boolean {
    return this.history.get(client)?.gaps.some((g) => seq >= g.from && seq <= g.to) ?? false;
  }

  private addGap(client: string, from: number, to: number): void {
    const h = this.history.get(client);
    if (!h || from > to) return;
    h.gaps.push({ from, to });
    if (h.gaps.length > REMEMBERED) h.gaps.shift();
  }

  private fillGap(client: string, seq: number): void {
    const h = this.history.get(client);
    if (!h) return;
    h.gaps = h.gaps.flatMap((g) =>
      seq < g.from || seq > g.to ? [g] : [{ from: g.from, to: seq - 1 }, { from: seq + 1, to: g.to }].filter((part) => part.from <= part.to),
    );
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

    const { hash, ...rest } = entry;
    const history = this.history.get(client)?.hashes;

    // At or behind the head: a redelivery (at-least-once delivery means an event can arrive again), an
    // event that was missing and comes late, or an event that does not belong there.
    if (st && cs <= st.client_seq) {
      const known = cs === st.client_seq ? { hash: st.hash, seen: true } : history?.get(cs);
      if (known?.seen && known.hash === hash) return { result: 'duplicate', alerts: [], apply: () => undefined };
      if (entryHash(rest) !== hash) alert('hash_mismatch', 'critical', `entry seq ${entry.seq}: hash does not match the entry contents`);
      else if (known?.seen) alert('chain_broken', 'critical', `two different entries claim client_seq ${cs}`);
      else if (known) {
        if (known.hash !== hash) alert('chain_broken', 'critical', `this is not the entry that client_seq ${cs + 1} links to`);
      }
      const before = cs === 1 ? { hash: GENESIS_HASH } : history?.get(cs - 1);
      if (alerts.length === 0 && before && before.hash !== event.client_chain.client_prev_hash) {
        alert('chain_broken', 'critical', `client_prev_hash does not match the hash of client_seq ${cs - 1}`);
      }
      if (alerts.length > 0) return { result: 'alerted', alerts, apply: () => undefined };
      // Not known to be missing: seen before this process started, or too long ago to remember.
      if (!this.inGap(client, cs)) return { result: 'duplicate', alerts: [], apply: () => undefined };
      return {
        result: 'late',
        alerts,
        change: { client, state: st, outcome: entry.outcome, late: true },
        apply: () => {
          this.fillGap(client, cs);
          this.remember(client, cs - 1, event.client_chain.client_prev_hash, false);
          this.remember(client, cs, hash, true);
          this.count(client, entry.outcome);
        },
      };
    }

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
        this.remember(client, cs - 1, event.client_chain.client_prev_hash, false);
        this.remember(client, cs, hash, true);
        this.addGap(client, (st?.client_seq ?? 0) + 1, cs - 1);
        this.count(client, entry.outcome);
        if (window) this.denials.set(client, window);
        if (raisedDenial) this.lastDenialAlert.set(client, at);
      },
    };
  }

  private count(client: string, outcome: Outcome): void {
    const u = this.usage.get(client) ?? new Map<Outcome, number>();
    u.set(outcome, (u.get(outcome) ?? 0) + 1);
    this.usage.set(client, u);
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
  /** How long an event that is ahead of its client's chain waits for the missing ones (default 30 s). */
  reorderWaitMs?: number;
  /** Called when the consumer stopped for good; the process should exit so that it is started again. */
  onStopped?: (err: Error) => void;
  retry?: { attempts: number; baseMs: number; sleep?: (ms: number) => Promise<void> };
}

/** An event that arrived before the ones it follows. */
interface Held {
  event: ToolCalledEvent;
  message: IncomingMessage;
  since: number;
}

/** Held events of all clients together; beyond this the client holding the most stops waiting. */
const MAX_HELD = 10_000;

export class AuditVerifierService {
  private readonly clock: () => Date;
  /** Per client, by client_seq. */
  private readonly held = new Map<string, Held[]>();
  private queue: Promise<unknown> = Promise.resolve();
  private timer: NodeJS.Timeout | undefined;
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
    for (const result of ['verified', 'anchored', 'late', 'duplicate', 'alerted', 'dead_lettered']) {
      deps.metrics.inc('mcp_verifier_events_total', 'tool.called events by verification result', { result }, 0);
    }
    deps.metrics.gauge('mcp_verifier_events_held', 'Events waiting for an earlier event of the same client', () => this.heldCount());
  }

  private heldCount(): number {
    let n = 0;
    for (const list of this.held.values()) n += list.length;
    return n;
  }

  async start(): Promise<void> {
    if (!this.loaded && this.store) {
      const snapshot = await this.store.load();
      if (snapshot) this.deps.verifier.restore(snapshot);
      this.loaded = true;
    }
    let checking = false;
    this.timer ??= setInterval(() => {
      if (checking) return;
      checking = true;
      this.releaseOverdue()
        .catch((err: unknown) => console.error('verifier: held events not checked yet:', err))
        .finally(() => (checking = false));
    }, 1000).unref();
    return startConsumer({
      consumer: this.deps.consumer,
      group: this.deps.group,
      topics: [this.deps.topics.toolCalls],
      fromBeginning: true,
      metrics: this.deps.metrics,
      handle: (m) => this.handle(m),
      ...(this.deps.onStopped ? { onStopped: this.deps.onStopped } : {}),
    });
  }

  /** Stops checking held events. Their offsets are not committed, so the next process reads them again. */
  async stop(): Promise<void> {
    clearInterval(this.timer);
    await this.queue;
  }

  /** One event at a time: the timer and the consumer change the same state. */
  private serial<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.queue.then(fn);
    this.queue = run.catch(() => undefined);
    return run;
  }

  /** Handles one message and returns the offset to commit: before the oldest message still held. */
  handle(message: IncomingMessage): Promise<string> {
    return this.serial(async () => {
      const event = await this.decode(message);
      if (event) await this.accept(event, message);
      return this.commitPoint(message);
    });
  }

  private commitPoint(message: IncomingMessage): string {
    let point = BigInt(nextOffset(message.offset));
    for (const { message: m } of [...this.held.values()].flat()) {
      if (m.topic === message.topic && m.partition === message.partition && BigInt(m.offset) < point) point = BigInt(m.offset);
    }
    return point.toString();
  }

  private async decode(message: IncomingMessage): Promise<ToolCalledEvent | undefined> {
    try {
      const event = decodeMessage(toolCalledSchema, message);
      if (message.key !== event.entry.client_id) {
        throw new PoisonMessageError('schema_validation', `key ${String(message.key)} does not match entry.client_id ${event.entry.client_id}`);
      }
      return event;
    } catch (err) {
      if (!(err instanceof PoisonMessageError)) throw err;
      await this.reject(message, err.reason, err.message);
      return undefined;
    }
  }

  private async reject(message: IncomingMessage, reason: string, error: string): Promise<void> {
    await deadLetter(this.deps.producer, this.deps.topics.toolCallsDlq, message, { group: this.deps.group, reason, error, attempts: 1, at: this.clock() });
    this.deps.metrics.inc('mcp_verifier_events_total', 'tool.called events by verification result', { result: 'dead_lettered' });
  }

  /** Checks the event now, or holds it when earlier events of its client are missing. */
  private async accept(event: ToolCalledEvent, message: IncomingMessage): Promise<void> {
    const client = event.entry.client_id;
    const cs = event.client_chain.client_seq;
    await this.refresh(event);
    const position = this.deps.verifier.position(client);
    if (position > 0 && cs > position + 1) {
      const list = this.held.get(client) ?? [];
      const same = list.find((h) => h.event.client_chain.client_seq === cs);
      if (!same) {
        list.push({ event, message, since: this.clock().getTime() });
        list.sort((a, b) => a.event.client_chain.client_seq - b.event.client_chain.client_seq);
        this.held.set(client, list);
        if (this.heldCount() > MAX_HELD) await this.release([...this.held].sort((a, b) => b[1].length - a[1].length)[0]![0]);
        return;
      }
      if (same.event.entry.hash === event.entry.hash) return; // the held event, delivered again
      await this.release(client); // two events claim one position: the checks below say so
    }
    await this.settle(event, message);
    await this.releaseFollowing(client);
  }

  /** Before calling something a gap or a break: another process of the group may have moved the client on. */
  private async refresh(event: ToolCalledEvent): Promise<void> {
    const { verifier } = this.deps;
    const client = event.entry.client_id;
    if (!this.store?.loadClient || verifier.follows(event) || event.client_chain.client_seq <= verifier.position(client)) return;
    const stored = await this.store.loadClient(client).catch((err: unknown) => {
      if (isDataError(err)) return undefined; // settle() rejects the event for the same reason
      throw err;
    });
    if (stored) verifier.adopt(client, stored);
  }

  /** Checks the held events of a client that now have their turn. */
  private async releaseFollowing(client: string): Promise<void> {
    const list = this.held.get(client);
    while (list?.[0] && list[0].event.client_chain.client_seq <= this.deps.verifier.position(client) + 1) {
      await this.settle(list[0].event, list[0].message);
      list.shift();
    }
    if (list?.length === 0) this.held.delete(client);
  }

  /** Stops waiting for what is missing before the client's first held event. */
  private async release(client: string): Promise<void> {
    const first = this.held.get(client)?.[0];
    if (!first) return;
    await this.refresh(first.event);
    await this.settle(first.event, first.message);
    this.held.get(client)!.shift();
    await this.releaseFollowing(client);
  }

  /** Checks the events that have waited long enough; what is still missing before them is a gap. */
  releaseOverdue(): Promise<void> {
    return this.serial(async () => {
      const latest = this.clock().getTime() - (this.deps.reorderWaitMs ?? 30_000);
      for (const client of [...this.held.keys()]) {
        while (this.held.get(client)?.[0] && this.held.get(client)!.some((h) => h.since <= latest)) await this.release(client);
      }
    });
  }

  /** Publishes the alerts of one event, records it and applies it. */
  private async settle(event: ToolCalledEvent, message: IncomingMessage): Promise<void> {
    const { metrics, verifier, producer, topics } = this.deps;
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
    if (verdict.change && this.store) {
      try {
        await this.store.record(verdict.change, verifier.snapshot());
      } catch (err) {
        if (!isDataError(err)) throw err;
        // A value the state table can never hold (a forged event): retrying would block the partition.
        await this.reject(message, 'schema_validation', `the event cannot be recorded: ${(err as Error).message}`);
        return;
      }
    }
    verdict.apply();
    if (verdict.change) {
      metrics.inc('mcp_verifier_client_calls_total', 'Verified tool calls per client and outcome', {
        client: event.entry.client_id,
        outcome: event.entry.outcome,
      });
    }
    metrics.inc('mcp_verifier_events_total', 'tool.called events by verification result', { result: verdict.result });
  }
}
