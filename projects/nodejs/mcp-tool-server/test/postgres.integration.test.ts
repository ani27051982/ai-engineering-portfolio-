// Author: Animesh Kumar Dubey

/**
 * Integration tests against a real Postgres. Skipped unless DATABASE_URL is set:
 *
 *   DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/mcp_server npm run test:integration
 *
 * Each describe block migrates a schema of its own and drops it afterwards.
 */
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { GENESIS_HASH } from '../src/audit.js';
import { hashKey } from '../src/clients.js';
import { DbAuthenticator, PgClientStore } from '../src/db/clients.js';
import { PgAuditStore, verifyAuditTable } from '../src/db/audit.js';
import { migrate } from '../src/db/migrate.js';
import { createPool, withTransaction } from '../src/db/pool.js';
import { PgTicketStore, PgTicketTracker } from '../src/db/tickets.js';
import { PgVerifierState } from '../src/db/verifierState.js';
import type { IncidentRequested } from '../src/events/schemas.js';
import { SharedProducer } from '../src/events/publisher.js';
import { StoreUnavailableError, TicketWorker } from '../src/events/ticketWorker.js';
import { AuditChainVerifier, AuditVerifierService } from '../src/events/verifier.js';
import { InMemoryKafka } from '../src/kafka/memory.js';
import { loadKafkaSettings } from '../src/kafka/config.js';
import { Metrics } from '../src/metrics.js';
import { connectHttp, makeServices, OPS_KEY, principalFor, READER_KEY, RETIRED_KEY, resultJson, startHttp, testClients } from './helpers.js';
import { createTestDatabase, DATABASE_URL, runId, type TestDatabase } from './integration.js';

const run = promisify(execFile);

function command(id: string, overrides: Partial<IncidentRequested> = {}): IncidentRequested {
  return {
    schema_version: 1,
    event_type: 'incident.requested',
    request_id: `req-00000000-0000-4000-8000-${id.padStart(12, '0')}`,
    requested_at: '2026-12-16T05:00:00.000Z',
    requested_by: 'ops',
    service: 'billing-worker',
    severity: 'sev3',
    title: 'Invoice queue backlog',
    description: '',
    ...overrides,
  };
}

/** Services whose clients, audit chain and tickets live in the test schema. */
async function pgServices(db: TestDatabase) {
  const store = new PgClientStore(db.pool);
  return makeServices({ auth: new DbAuthenticator(store), audit: new PgAuditStore(db.pool), tickets: new PgTicketStore(db.pool) });
}

describe.skipIf(!DATABASE_URL)('Postgres integration', { timeout: 60_000 }, () => {
  let db: TestDatabase;

  beforeAll(async () => {
    db = await createTestDatabase('it_pg');
    await new PgClientStore(db.pool).upsert(testClients());
  }, 60_000);

  afterAll(async () => {
    await db?.drop();
  }, 30_000);

  it('migrations create every table, and a second run applies nothing', async () => {
    const { rows } = await db.pool.query<{ table_name: string }>(
      `SELECT table_name FROM information_schema.tables WHERE table_schema = $1 ORDER BY table_name`,
      [db.settings.schema],
    );
    expect(rows.map((r) => r.table_name)).toEqual([
      'audit_chain_head',
      'audit_log',
      'clients',
      'incident_tickets',
      'pgmigrations',
      'ticket_requests',
      'verifier_client_state',
      'verifier_usage',
    ]);
    expect(await migrate(db.settings)).toEqual([]);
  });

  it('honours sslmode in DATABASE_URL: disable is plaintext, require is TLS or refused by a server without TLS', async () => {
    const sslInUse = async (mode: string): Promise<boolean> => {
      const url = new URL(db.settings.url);
      url.searchParams.set('sslmode', mode);
      const pool = createPool({ ...db.settings, url: url.toString(), poolMax: 1 });
      try {
        const { rows } = await pool.query<{ ssl: boolean }>('SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()');
        return rows[0]!.ssl;
      } finally {
        await pool.end();
      }
    };
    expect(await sslInUse('disable')).toBe(false);
    const required = await sslInUse('require').catch((err: unknown) => err);
    if (required instanceof Error) expect(required.message).toMatch(/does not support SSL/);
    else expect(required).toBe(true);
  });

  it('seeds clients, authenticates by key digest, and never un-revokes on a re-seed', async () => {
    const store = new PgClientStore(db.pool);
    const auth = new DbAuthenticator(store);
    expect((await auth.authenticate(READER_KEY))?.clientId).toBe('reader');
    expect((await auth.authenticate(OPS_KEY))?.scopes.has('incidents:write')).toBe(true);
    expect(await auth.authenticate(RETIRED_KEY)).toBeUndefined(); // disabled in the file, revoked in the table
    expect(await auth.authenticate('not-a-registered-key-123')).toBeUndefined();

    const again = await store.upsert(testClients({ reader: { description: 'updated' } }));
    expect(again).toMatchObject({ inserted: 0, updated: 3 });
    expect((await store.list()).find((c) => c.id === 'reader')?.description).toBe('updated');

    await store.upsert(testClients({ retired: { disabled: false } }));
    expect(await auth.authenticate(RETIRED_KEY)).toBeUndefined();

    // A plaintext key in the digest column is refused by the CHECK constraint.
    await expect(
      db.pool.query(`INSERT INTO clients (id, key_sha256, scopes) VALUES ('bad', 'not-a-digest', '{status:read}')`),
    ).rejects.toThrow(/check constraint/);
  });

  it('writes every call over HTTP to one chain that verifies from the table', async () => {
    const services = await pgServices(db);
    const http = await startHttp(services);
    try {
      const ops = await connectHttp(http.url, OPS_KEY);
      const reader = await connectHttp(http.url, READER_KEY);
      await reader.callTool({ name: 'get_service_status', arguments: { service: 'billing-worker' } });
      await reader.callTool({ name: 'create_incident_ticket', arguments: { service: 'billing-worker' } }); // denied
      const created = resultJson(
        (await ops.callTool({
          name: 'create_incident_ticket',
          arguments: { service: 'billing-worker', severity: 'sev3', title: 'Invoice queue backlog', reporter_email: 'oncall@tidewell.example', dry_run: false },
        })) as CallToolResult,
      );
      await ops.callTool({ name: 'query_metrics', arguments: { service: 'route-planner', metric: 'cpu_pct', window_minutes: 1440, step_minutes: 1 } }); // invalid
      await ops.close();
      await reader.close();

      expect(created.ticket_id).toBe('INC-3001');
      const ticket = await db.pool.query('SELECT t.id, r.status, r.attempts FROM incident_tickets t JOIN ticket_requests r USING (request_id)');
      expect(ticket.rows).toEqual([{ id: 'INC-3001', status: 'created', attempts: 1 }]);

      const { rows } = await db.pool.query(
        'SELECT seq, client_id, tool, outcome, reason, client_seq, args FROM audit_log ORDER BY seq',
      );
      expect(rows.map((r) => [r.seq, r.client_id, r.tool, r.outcome, r.client_seq])).toEqual([
        [1, 'reader', 'get_service_status', 'ok', 1],
        [2, 'reader', 'create_incident_ticket', 'denied', 2],
        [3, 'ops', 'create_incident_ticket', 'ok', 1],
        [4, 'ops', 'query_metrics', 'invalid', 2],
      ]);
      expect(rows[2].args.reporter_email).toBe('[REDACTED]');
      expect(JSON.stringify(rows)).not.toContain('oncall@tidewell.example');

      const verified = await verifyAuditTable(db.pool);
      expect(verified).toMatchObject({ ok: true, entries: 4 });
      expect(await services.audit.status()).toEqual({ entries: 4, head_hash: verified.headHash });

      const health = await fetch(`${http.url}/health`).then((r) => r.json());
      expect(health).toMatchObject({ clients: 3, audit: { entries: 4, head_hash: verified.headHash } });
    } finally {
      await http.close();
    }
  });

  it('the admin API lists clients from the table and reads and verifies the audit chain in Postgres', async () => {
    const services = await pgServices(db);
    services.settings.adminKeySha256 = hashKey('test-admin-key-0009');
    const http = await startHttp(services);
    const get = (path: string) => fetch(`${http.url}${path}`, { headers: { authorization: 'Bearer test-admin-key-0009' } }).then((r) => r.json() as Promise<any>);
    try {
      await services.gateway.call((await services.auth.authenticate(READER_KEY))!, 'test', 'get_service_status', { service: 'tracking-web' });
      const status = await services.audit.status();

      const clients = await get('/admin/clients');
      expect(clients.backend).toBe('postgres');
      expect(clients.clients.map((c: { id: string; disabled: boolean }) => [c.id, c.disabled])).toEqual([
        ['ops', false],
        ['reader', false],
        ['retired', true],
      ]);

      const page = await get('/admin/audit?limit=2');
      expect(page).toMatchObject({ backend: 'postgres', chain_length: status.entries, head_hash: status.head_hash });
      expect(page.entries[0]).toMatchObject({ seq: status.entries, client_id: 'reader', tool: 'get_service_status', outcome: 'ok', hash: status.head_hash });
      expect(page.entries[1].seq).toBe(status.entries - 1);
      expect(page.entries[0].prev_hash).toBe(page.entries[1].hash);

      expect(await get('/admin/audit/verify')).toMatchObject({ backend: 'postgres', ok: true, entries: status.entries, head_hash: status.head_hash });
    } finally {
      await http.close();
    }
  });

  it('keeps one gapless chain when two writers with their own pools append concurrently', async () => {
    const pools = [createPool(db.settings), createPool(db.settings)];
    try {
      const stores = pools.map((p) => new PgAuditStore(p));
      const before = (await stores[0]!.status()).entries;
      await Promise.all(
        Array.from({ length: 40 }, (_, i) =>
          stores[i % 2]!.appendLinked({ client_id: i % 3 === 0 ? 'reader' : 'ops', transport: 'test', tool: 'get_service_status', args: { i }, outcome: 'ok', latency_ms: 0.1 }),
        ),
      );
      const verified = await verifyAuditTable(db.pool);
      expect(verified).toMatchObject({ ok: true, entries: before + 40 });
      const { rows } = await db.pool.query('SELECT count(*)::int AS n, max(seq) AS max FROM audit_log');
      expect(rows[0]).toEqual({ n: before + 40, max: before + 40 });
    } finally {
      await Promise.all(pools.map((p) => p.end()));
    }
  });

  it('is append-only, rejects rows that do not link, and verify catches an edit made with the triggers off', async () => {
    await expect(db.pool.query(`UPDATE audit_log SET outcome = 'ok' WHERE seq = 2`)).rejects.toThrow(/append-only: UPDATE/);
    await expect(db.pool.query('DELETE FROM audit_log WHERE seq = 1')).rejects.toThrow(/append-only: DELETE/);
    await expect(db.pool.query('TRUNCATE audit_log')).rejects.toThrow(/append-only: TRUNCATE/);

    const head = (await db.pool.query<{ seq: number }>('SELECT seq FROM audit_chain_head')).rows[0]!.seq;
    await expect(
      db.pool.query(
        `INSERT INTO audit_log (seq, ts, client_id, transport, tool, args, outcome, latency_ms, prev_hash, hash, client_seq, client_prev_hash)
         VALUES ($1, now(), 'ops', 'test', 'x', '{}', 'ok', 0, $2, $3, 99, $2)`,
        [head + 1, GENESIS_HASH, 'a'.repeat(64)],
      ),
    ).rejects.toThrow(/does not link/);

    // Someone with the rights to switch the trigger off rewrites the denial as a success.
    const client = await db.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('ALTER TABLE audit_log DISABLE TRIGGER audit_log_no_update_delete');
      await client.query(`UPDATE audit_log SET outcome = 'ok' WHERE seq = 2`);
      const tampered = await verifyAuditTable(client); // inside the transaction that made the edit
      expect(tampered).toMatchObject({ ok: false, entries: 1, error: { line: 2, reason: 'hash does not match the entry contents' } });
      await client.query('ROLLBACK');
    } finally {
      client.release();
    }
    expect((await verifyAuditTable(db.pool)).ok).toBe(true);
  });

  it('stores and verifies whatever a caller sends as a tool name or argument', async () => {
    const services = await pgServices(db);
    const reader = principalFor(makeServices(), 'reader');
    const before = (await services.audit.status()).entries;
    const names = ['\ud800', `${'a'.repeat(99)}\u{1F600}`, 'x\u0000y', '', '\u{1F600}'.repeat(60), 'constructor'];
    for (const name of names) {
      const args = { text: 'a\u0000b \ud83d', big: 1e300, minus: -0, long: '\u{1F600}'.repeat(200), ['k\u0000\udc00']: [null, true] };
      expect(resultJson(await services.gateway.call(reader, 'test', name, args)).error).toBe('tool_not_available');
    }
    expect(await verifyAuditTable(db.pool)).toMatchObject({ ok: true, entries: before + names.length });
  });

  it('verifies rows whose tool name an earlier version hashed before the driver changed it, and only those', async () => {
    const store = new PgAuditStore(db.pool);
    const before = (await store.status()).entries;
    // The earlier version passed the name on unchanged.
    for (const tool of ['\ud800', `${'a'.repeat(99)}\ud83d`, 'x\uFFFD \udfff y']) {
      await store.appendLinked({ client_id: 'reader', transport: 'http', tool, args: {}, outcome: 'denied', reason: 'unknown_tool', latency_ms: 0.1 });
    }
    expect(await verifyAuditTable(db.pool)).toMatchObject({ ok: true, entries: before + 3 });
    const client = await db.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('ALTER TABLE audit_log DISABLE TRIGGER audit_log_no_update_delete');
      await client.query(`UPDATE audit_log SET outcome = 'ok' WHERE seq = $1`, [before + 1]);
      expect(await verifyAuditTable(client)).toMatchObject({ ok: false, error: { line: before + 1, reason: 'hash does not match the entry contents' } });
      await client.query('ROLLBACK');
    } finally {
      client.release();
    }
  });

  it('is intact in every check made while replicas append', async () => {
    const writer = createPool(db.settings);
    try {
      const store = new PgAuditStore(writer);
      let stop = false;
      const writing = (async () => {
        while (!stop) await store.appendLinked({ client_id: 'ops', transport: 'test', tool: 'get_service_status', args: {}, outcome: 'ok', latency_ms: 0.1 });
      })();
      const problems = [];
      for (let i = 0; i < 100; i++) {
        const result = await verifyAuditTable(db.pool, 50);
        if (!result.ok) problems.push(result.error);
      }
      stop = true;
      await writing;
      expect(problems).toEqual([]);
    } finally {
      await writer.end();
    }
  });

  it('finds a deleted tail, a deleted row and a row added behind the head', async () => {
    const attempt = async (sql: string) => {
      const client = await db.pool.connect();
      try {
        await client.query('BEGIN');
        await client.query('ALTER TABLE audit_log DISABLE TRIGGER USER');
        await client.query(sql);
        return (await verifyAuditTable(client)).error;
      } finally {
        await client.query('ROLLBACK');
        client.release();
      }
    };
    const n = (await new PgAuditStore(db.pool).status()).entries;
    expect(await attempt('DELETE FROM audit_log WHERE seq > (SELECT max(seq) - 2 FROM audit_log)')).toEqual({
      line: n - 1,
      reason: `audit_chain_head says seq ${n}, the table ends at seq ${n - 2}`,
    });
    expect(await attempt('DELETE FROM audit_log WHERE seq = 3')).toEqual({ line: 4, reason: 'expected seq 3, found 4' });
    expect(await attempt('UPDATE audit_chain_head SET seq = seq - 1')).toMatchObject({ line: n + 1 });
  });

  it('verify-audit --db and the clients CLI work against the schema', async () => {
    const env = { ...process.env, DATABASE_URL: db.settings.url, DATABASE_SCHEMA: db.settings.schema, REDIS_URL: '' };
    const ok = await run('node_modules/.bin/tsx', ['scripts/verify-audit.ts', '--db'], { env });
    expect(ok.stdout).toMatch(/^OK: \d+ entries, chain intact, head [0-9a-f]{64}/);

    const listed = await run('node_modules/.bin/tsx', ['src/db/cli.ts', 'list'], { env });
    expect(listed.stdout).toContain('retired');
    const revoked = await run('node_modules/.bin/tsx', ['src/db/cli.ts', 'revoke', 'reader'], { env });
    expect(revoked.stdout).toContain('revoked reader');
    expect(await new DbAuthenticator(new PgClientStore(db.pool)).authenticate(READER_KEY)).toBeUndefined();
    const missing = await run('node_modules/.bin/tsx', ['src/db/cli.ts', 'revoke', 'nobody'], { env }).catch((e: { code: number }) => e);
    expect(missing).toMatchObject({ code: 1 });
  });
});

describe.skipIf(!DATABASE_URL)('Postgres connections', { timeout: 60_000 }, () => {
  it('several processes that start at once all migrate, one after the other', async () => {
    const settings = { url: DATABASE_URL!, schema: runId('it_mig'), poolMax: 1, migrateOnStart: true };
    try {
      const applied = await Promise.all(Array.from({ length: 5 }, () => migrate(settings)));
      expect(applied.map((a) => a.length).sort()).toEqual([0, 0, 0, 0, 4]);
    } finally {
      const pool = createPool(settings);
      await pool.query(`DROP SCHEMA IF EXISTS ${settings.schema} CASCADE`);
      await pool.end();
    }
  });

  it('limits every statement and every transaction left open, and does not reuse a connection that broke', async () => {
    const pool = createPool({ url: DATABASE_URL!, schema: 'public', poolMax: 1, migrateOnStart: false });
    try {
      const { rows } = await pool.query(`SELECT current_setting('statement_timeout') AS s, current_setting('idle_in_transaction_session_timeout') AS i`);
      expect(rows[0]).toEqual({ s: '10s', i: '15s' });
      const pid = async () => (await pool.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!.pid;
      const first = await pid();
      await expect(withTransaction(pool, (c) => c.query('SELECT pg_terminate_backend(pg_backend_pid())'))).rejects.toThrow();
      expect(await pid()).not.toBe(first);
    } finally {
      await pool.end();
    }
  });
});

describe.skipIf(!DATABASE_URL)('Postgres ticket tracker and verifier state', { timeout: 60_000 }, () => {
  let db: TestDatabase;

  beforeAll(async () => {
    db = await createTestDatabase('it_pgt');
  }, 60_000);

  afterAll(async () => {
    await db?.drop();
  }, 30_000);

  it('creates one ticket per request id, even for two trackers racing on the same command', async () => {
    const a = new PgTicketTracker(db.pool);
    const b = new PgTicketTracker(createPool(db.settings));
    const cmd = command('1');
    const [one, two] = await Promise.all([a.create(cmd), b.create(cmd)]);
    expect(one.id).toBe(two.id);
    expect(one.id).toMatch(/^INC-30\d\d$/);
    expect((await a.findByRequest(cmd.request_id))?.id).toBe(one.id);
    const { rows } = await db.pool.query('SELECT count(*)::int AS n FROM incident_tickets WHERE request_id = $1', [cmd.request_id]);
    expect(rows[0].n).toBe(1);

    // The unique constraint itself, without the tracker's ON CONFLICT.
    await expect(
      db.pool.query(
        `INSERT INTO incident_tickets (id, request_id, service, severity, title, created_by) VALUES ('INC-9999', $1, 'billing-worker', 'sev3', 'Duplicate ticket', 'ops')`,
        [cmd.request_id],
      ),
    ).rejects.toThrow(/incident_tickets_request_id_unique/);
  });

  it('records failed requests and never downgrades a created one', async () => {
    const tracker = new PgTicketTracker(db.pool);
    const failed = command('2');
    await tracker.recordFailed(failed, 4, 'tracker down');
    const created = command('1');
    await tracker.recordFailed(created, 4, 'late failure');
    const { rows } = await db.pool.query('SELECT request_id, status, attempts, error FROM ticket_requests ORDER BY request_id');
    expect(rows.map((r) => [r.request_id.slice(-1), r.status, r.attempts, r.error])).toEqual([
      ['1', 'created', 1, null],
      ['2', 'failed', 4, 'tracker down'],
    ]);
  });

  it('the ticket worker on the in-memory broker creates once for a duplicated command', async () => {
    const kafka = new InMemoryKafka();
    const settings = loadKafkaSettings({ KAFKA_ENABLED: 'true' });
    const metrics = new Metrics();
    const worker = new TicketWorker({
      consumer: kafka.consumer('worker'),
      producer: new SharedProducer(kafka.producer()),
      tracker: new PgTicketTracker(db.pool),
      topics: settings.topics,
      group: 'worker',
      metrics,
      maxAttempts: 2,
      backoffBaseMs: 1,
    });
    await worker.start();
    const cmd = command('3');
    const producer = new SharedProducer(kafka.producer());
    const message = { key: cmd.service, value: JSON.stringify(cmd), headers: { 'schema-version': '1', 'event-type': 'incident.requested', 'content-type': 'application/json' } };
    await producer.send(settings.topics.incidentCommands, [message]);
    await producer.send(settings.topics.incidentCommands, [message]);
    await kafka.drainAll();
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'created' })).toBe(1);
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'duplicate' })).toBe(1);
    const { rows } = await db.pool.query('SELECT count(*)::int AS n FROM incident_tickets WHERE request_id = $1', [cmd.request_id]);
    expect(rows[0].n).toBe(1);
  });

  it('keeps verifier chain heads and usage per group, counts each event once, and resumes after a restart', async () => {
    const kafka = new InMemoryKafka();
    const kafkaServices = makeServices({ settings: { kafka: loadKafkaSettings({ KAFKA_ENABLED: 'true' }) }, kafkaClients: kafka, kafkaStatusGroup: 'status' });
    kafkaServices.kafka!.start();
    const reader = principalFor(kafkaServices, 'reader');
    await kafkaServices.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' });
    await kafkaServices.gateway.call(reader, 'test', 'create_incident_ticket', {});
    await kafkaServices.kafka!.publisher.flush(5000);

    const startVerifier = async () => {
      const metrics = new Metrics();
      const verifier = new AuditChainVerifier({ denialThreshold: 5, denialWindowMs: 60_000 });
      const settings = kafkaServices.settings.kafka;
      const service = new AuditVerifierService({
        consumer: kafka.consumer('verifier'),
        producer: new SharedProducer(kafka.producer()),
        topics: settings.topics,
        group: 'verifier',
        metrics,
        verifier,
        stateStore: new PgVerifierState(db.pool, 'verifier'),
      });
      await service.start();
      await kafka.drainAll();
      return { metrics, verifier };
    };

    const first = await startVerifier();
    expect(first.verifier.usageFor('reader')).toEqual({ ok: 1, denied: 1 });
    const state = new PgVerifierState(db.pool, 'verifier');
    expect(await state.load()).toMatchObject({ clients: { reader: { client_seq: 2, entry_seq: 2 } }, usage: { reader: { ok: 1, denied: 1 } } });

    // The same event recorded twice (a crash between the database commit and the offset commit).
    const snapshot = (await state.load())!;
    await state.record({ client: 'reader', state: snapshot.clients.reader!, outcome: 'ok' });
    expect((await state.load())!.usage.reader).toEqual({ ok: 1, denied: 1 });

    // A new verifier process for the group resumes from Postgres and continues the chain.
    await kafkaServices.gateway.call(reader, 'test', 'get_service_status', { service: 'route-planner' });
    await kafkaServices.kafka!.publisher.flush(5000);
    const second = await startVerifier();
    expect(second.metrics.value('mcp_verifier_events_total', { result: 'verified' })).toBe(1);
    expect(second.metrics.value('mcp_verifier_events_total', { result: 'anchored' })).toBe(0);
    expect(second.verifier.usageFor('reader')).toEqual({ ok: 2, denied: 1 });
    expect(await new PgVerifierState(db.pool, 'other-group').load()).toBeUndefined();
    await kafkaServices.kafka!.close(1000);
  });

  it('dead-letters a command the ticket table can never hold and goes on with the next one', async () => {
    const kafka = new InMemoryKafka(1);
    const settings = loadKafkaSettings({ KAFKA_ENABLED: 'true' });
    const metrics = new Metrics();
    await new TicketWorker({
      consumer: kafka.consumer('worker'),
      producer: new SharedProducer(kafka.producer()),
      tracker: new PgTicketTracker(db.pool),
      topics: settings.topics,
      group: 'worker',
      metrics,
      maxAttempts: 2,
      backoffBaseMs: 1,
    }).start();
    const good = command('5');
    // A NUL, an id the table's check refuses, and three characters that zod counts as six.
    for (const cmd of [command('4', { title: 'Backlog\u0000 again' }), command('4', { request_id: 'no-prefix' }), command('4', { title: '\u{1F600}\u{1F600}\u{1F600}' }), good]) {
      kafka.append(settings.topics.incidentCommands, { key: cmd.service, value: JSON.stringify(cmd), headers: {} });
    }
    await kafka.drainAll();
    expect(kafka.messages(settings.topics.incidentCommandsDlq)).toHaveLength(3);
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'created' })).toBe(1);

    const tickets = new PgTicketStore(db.pool);
    expect(await tickets.findRequest(good.request_id)).toMatchObject({ status: 'created', requested_by: 'ops', requested_at: '2026-12-16T05:00:00.000Z', error: null });
    expect(await tickets.findRequest('req-unknown')).toBeUndefined();
  });

  it('says that the database, not the command, is the problem in an outage', async () => {
    const pool = createPool({ ...db.settings, url: 'postgresql://portfolio:portfolio@127.0.0.1:1/mcp_server' });
    await expect(new PgTicketTracker(pool).create(command('6'))).rejects.toBeInstanceOf(StoreUnavailableError);
    await expect(new PgTicketTracker(pool).recordFailed(command('6'), 1, 'x')).rejects.toThrow(/ECONNREFUSED/);
    await pool.end();
  });

  it('verifier state: one client read back, a late event counted without moving the head, a forged number refused', async () => {
    const state = new PgVerifierState(db.pool, 'late-group');
    const at = (client_seq: number) => ({ client: 'ops', state: { client_seq, hash: 'a'.repeat(64), entry_seq: client_seq }, outcome: 'ok' as const });
    await state.record(at(5));
    await state.record({ ...at(5), outcome: 'denied', late: true });
    expect(await state.loadClient('ops')).toEqual({ state: at(5).state, usage: { ok: 1, denied: 1 } });
    expect(await state.loadClient('nobody')).toBeUndefined();
    await expect(state.record(at(2 ** 40))).rejects.toMatchObject({ code: '22003' });
  });
});
