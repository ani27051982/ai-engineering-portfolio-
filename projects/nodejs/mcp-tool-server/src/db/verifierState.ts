// Author: Animesh Kumar Dubey

/**
 * The audit verifier's state in Postgres, per consumer group: each client's chain head and its call
 * counts by outcome. One transaction per verified event. The chain-head upsert only moves forward
 * (client_seq must grow), and the usage count is incremented only when the head moved, so an event
 * handled twice (a crash after this commit and before the Kafka offset commit) is counted once.
 */
import { OUTCOMES, type Outcome } from '../audit.js';
import type { ClientState, StateChange, VerifierSnapshot, VerifierStateStore } from '../events/verifier.js';
import { withTransaction, type Pool } from './pool.js';

export class PgVerifierState implements VerifierStateStore {
  constructor(
    private readonly pool: Pool,
    readonly group: string,
  ) {}

  async load(): Promise<VerifierSnapshot | undefined> {
    const heads = await this.pool.query<ClientState & { client_id: string }>(
      'SELECT client_id, client_seq, hash, entry_seq FROM verifier_client_state WHERE consumer_group = $1',
      [this.group],
    );
    const usage = await this.pool.query<{ client_id: string; outcome: Outcome; calls: number }>(
      'SELECT client_id, outcome, calls FROM verifier_usage WHERE consumer_group = $1',
      [this.group],
    );
    if (heads.rows.length === 0 && usage.rows.length === 0) return undefined;
    const snapshot: VerifierSnapshot = { clients: {}, usage: {} };
    for (const r of heads.rows) snapshot.clients[r.client_id] = { client_seq: r.client_seq, hash: r.hash, entry_seq: r.entry_seq };
    for (const r of usage.rows) {
      if (!(OUTCOMES as readonly string[]).includes(r.outcome)) continue;
      (snapshot.usage[r.client_id] ??= {})[r.outcome] = r.calls;
    }
    return snapshot;
  }

  async record(change: StateChange): Promise<void> {
    await withTransaction(this.pool, async (c) => {
      const moved = await c.query(
        `INSERT INTO verifier_client_state (consumer_group, client_id, client_seq, hash, entry_seq)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (consumer_group, client_id) DO UPDATE
           SET client_seq = EXCLUDED.client_seq, hash = EXCLUDED.hash, entry_seq = EXCLUDED.entry_seq, updated_at = now()
           WHERE verifier_client_state.client_seq < EXCLUDED.client_seq`,
        [this.group, change.client, change.state.client_seq, change.state.hash, change.state.entry_seq],
      );
      if (moved.rowCount !== 1) return;
      await c.query(
        `INSERT INTO verifier_usage (consumer_group, client_id, outcome, calls) VALUES ($1, $2, $3, 1)
         ON CONFLICT (consumer_group, client_id, outcome) DO UPDATE SET calls = verifier_usage.calls + 1`,
        [this.group, change.client, change.outcome],
      );
    });
  }
}
