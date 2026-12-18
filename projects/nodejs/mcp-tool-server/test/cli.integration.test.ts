// Author: Animesh Kumar Dubey

/**
 * The database and Kafka command-line modules run in-process against real services (Postgres for the
 * clients CLI, Redis for dropping cached client records, Kafka for create-topics). Each part is
 * skipped unless its variable (DATABASE_URL, REDIS_URL, KAFKA_BOOTSTRAP_SERVERS) is set, and each
 * run uses its own schema, key prefix and topics.
 */
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { PgClientStore } from '../src/db/clients.js';
import { loadKafkaSettings } from '../src/kafka/config.js';
import { kafkaConfig } from '../src/kafka/kafkajs.js';
import { tempDir, testClients } from './helpers.js';
import { createTestDatabase, DATABASE_URL, kafkaSecurityEnv, KAFKA_BROKERS, REDIS_URL, runId, type TestDatabase } from './integration.js';
import { runModule } from './modules.js';

const CLI = '../src/db/cli.js';

describe.skipIf(!DATABASE_URL)('database CLI (in-process, Postgres)', { timeout: 60_000 }, () => {
  let db: TestDatabase;
  let env: Record<string, string | undefined>;
  const prefix = `mcp:${runId('cli')}:`;

  beforeAll(async () => {
    db = await createTestDatabase('it_cli');
    env = { DATABASE_URL: db.settings.url, DATABASE_SCHEMA: db.settings.schema, REDIS_URL: REDIS_URL ?? '', REDIS_KEY_PREFIX: prefix };
  }, 60_000);

  afterAll(async () => {
    await db?.drop();
  }, 30_000);

  it('migrates: nothing to do on a current schema, one step down, and back up', async () => {
    expect(await runModule(CLI, ['migrate'], env)).toMatchObject({ code: 0, out: 'no migrations to run' });
    const down = await runModule(CLI, ['migrate', 'down'], env);
    expect(down.code).toBe(0);
    expect(down.out).toMatch(/^rolled back: \S+/);
    const up = await runModule(CLI, ['migrate'], env);
    expect(up.code).toBe(0);
    expect(up.out).toBe(down.out.replace('rolled back', 'applied'));
  });

  it('seeds, lists and revokes clients', async () => {
    const file = join(tempDir(), 'clients.json');
    writeFileSync(file, JSON.stringify({ clients: testClients() }));

    const seeded = await runModule(CLI, ['seed-clients', file], env);
    expect(seeded.code).toBe(0);
    expect(seeded.out).toBe(`seeded 3 clients from ${file}: 3 inserted, 0 updated`);
    expect((await runModule(CLI, ['seed-clients', file], env)).out).toContain('0 inserted, 3 updated');

    const listed = await runModule(CLI, ['list'], env);
    expect(listed.code).toBe(0);
    expect(listed.out.split('\n')).toHaveLength(3);
    expect(listed.out).toMatch(/^reader\s+active /m);
    expect(listed.out).toMatch(/^retired\s+revoked/m);

    const revoked = await runModule(CLI, ['revoke', 'reader'], env);
    expect(revoked.code).toBe(0);
    expect(revoked.out).toContain('revoked reader');
    if (REDIS_URL) expect(revoked.out).toMatch(/dropped \d+ cached record\(s\)/);
    const store = new PgClientStore(db.pool);
    expect((await store.list()).find((c) => c.id === 'reader')?.disabled).toBe(true);

    expect(await runModule(CLI, ['revoke', 'nobody'], env)).toMatchObject({ code: 1, err: 'no client nobody' });
    expect(await runModule(CLI, ['revoke'], env)).toMatchObject({ code: 2, err: 'usage: revoke <client id>' });
    expect((await runModule(CLI, ['frobnicate'], env)).code).toBe(2);
  });

  it('a failing command exits with 1 and prints the error', async () => {
    const run = await runModule(CLI, ['seed-clients', join(tempDir(), 'missing.json')], env);
    expect(run.code).toBe(1);
    expect(run.err).not.toBe('');
  });
});

describe.skipIf(!KAFKA_BROKERS)('Kafka topics CLI (in-process, real broker)', { timeout: 60_000 }, () => {
  const run = runId('itcli');
  const topicEnv = {
    ...kafkaSecurityEnv(),
    KAFKA_BOOTSTRAP_SERVERS: KAFKA_BROKERS,
    KAFKA_PARTITIONS: '1',
    KAFKA_TOPIC_TOOL_CALLS: `${run}.tool-calls`,
    KAFKA_TOPIC_ALERTS: `${run}.alerts`,
    KAFKA_TOPIC_TOOL_CALLS_DLQ: `${run}.tool-calls.dlq`,
    KAFKA_TOPIC_INCIDENT_COMMANDS: `${run}.incident-commands`,
    KAFKA_TOPIC_INCIDENT_EVENTS: `${run}.incident-events`,
    KAFKA_TOPIC_INCIDENT_COMMANDS_DLQ: `${run}.incident-commands.dlq`,
  } as Record<string, string | undefined>;

  afterAll(async () => {
    const settings = loadKafkaSettings(topicEnv as NodeJS.ProcessEnv);
    const { Kafka, logLevel } = await import('kafkajs');
    const admin = new Kafka({ ...kafkaConfig(settings), logLevel: logLevel.ERROR }).admin();
    await admin.connect();
    await admin.deleteTopics({ topics: Object.values(settings.topics), timeout: 10_000 }).catch(() => undefined);
    await admin.disconnect();
  }, 30_000);

  it('creates the missing topics once', async () => {
    const first = await runModule('../src/kafka/cli.js', ['create-topics'], topicEnv);
    expect(first.code).toBe(0);
    expect(first.out).toContain('created 6 of 6 topics (1 partitions, replication factor 1)');
    expect(first.out).toContain(`${run}.tool-calls`);
    const second = await runModule('../src/kafka/cli.js', ['create-topics'], topicEnv);
    expect(second.out).toContain('created 0 of 6 topics (1 partitions, replication factor 1)');
  });
});
