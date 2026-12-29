// Tests for the worker ops server helpers and the command-line modules run in-process: the Kafka
// topics CLI and the database CLI without a database. The database CLI against Postgres is in
// postgres.integration.test.ts.
//
// Author: Animesh Kumar Dubey

import { afterEach, describe, expect, it, vi } from 'vitest';
import { Metrics } from '../src/metrics.js';
import { exitWhenStopped, onShutdown, positiveIntEnv, startOpsServer, startWithRetry } from '../src/workers/opsServer.js';
import { runModule } from './modules.js';

describe('worker ops server', () => {
  afterEach(() => {
    vi.useRealTimers();
    delete process.env.OPS_TEST_INT;
  });

  it('serves health and metrics, and 404 for anything else', async () => {
    const metrics = new Metrics();
    const server = startOpsServer('127.0.0.1', 0, metrics, () => ({ status: 'ok', role: 'test' }));
    await new Promise((r) => server.once('listening', r));
    const { port } = server.address() as { port: number };
    try {
      const health = await fetch(`http://127.0.0.1:${port}/health`);
      expect(health.status).toBe(200);
      expect(await health.json()).toEqual({ status: 'ok', role: 'test' });
      const m = await fetch(`http://127.0.0.1:${port}/metrics`);
      expect(m.status).toBe(200);
      expect(m.headers.get('content-type')).toContain('text/plain');
      expect(await m.text()).toBe(metrics.render());
      const missing = await fetch(`http://127.0.0.1:${port}/nope`);
      expect(missing.status).toBe(404);
      expect(await missing.json()).toEqual({ error: 'not_found' });
      expect((await fetch(`http://127.0.0.1:${port}/health`, { method: 'POST' })).status).toBe(404);
    } finally {
      await new Promise((r) => server.close(r));
    }
  });

  it('reads positive integers from the environment', () => {
    expect(positiveIntEnv('OPS_TEST_INT', 7)).toBe(7);
    process.env.OPS_TEST_INT = '';
    expect(positiveIntEnv('OPS_TEST_INT', 7)).toBe(7);
    process.env.OPS_TEST_INT = '42';
    expect(positiveIntEnv('OPS_TEST_INT', 7)).toBe(42);
    for (const bad of ['0', '-3', '1.5', 'ten']) {
      process.env.OPS_TEST_INT = bad;
      expect(() => positiveIntEnv('OPS_TEST_INT', 7)).toThrow(`OPS_TEST_INT must be a positive integer, got "${bad}"`);
    }
  });

  it('exits with 1 when the consumer stopped for good, so that the process is started again', () => {
    const exit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never);
    const error = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    exitWhenStopped('ticket worker')(new Error('SASL authentication failed'));
    expect(exit).toHaveBeenCalledWith(1);
    expect(error.mock.calls[0]![0]).toContain('ticket worker: the consumer stopped');
    exit.mockRestore();
    error.mockRestore();
  });

  it('retries a failing start with a doubling, capped delay', async () => {
    vi.useFakeTimers();
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    let attempts = 0;
    const started = startWithRetry(
      'worker',
      async () => {
        attempts += 1;
        if (attempts < 4) throw new Error(`broker down ${attempts}`);
      },
      3000,
    );
    await vi.advanceTimersByTimeAsync(1000 + 2000 + 3000);
    await started;
    expect(attempts).toBe(4);
    expect(warn.mock.calls.map((c) => String(c[0]))).toEqual([
      'worker: start failed, retrying in 1000 ms: broker down 1',
      'worker: start failed, retrying in 2000 ms: broker down 2',
      'worker: start failed, retrying in 3000 ms: broker down 3',
    ]);
    warn.mockRestore();
  });

  it('stops once on the first signal and exits, logging a failed stop', async () => {
    const before = { int: process.listeners('SIGINT'), term: process.listeners('SIGTERM') };
    const exit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never);
    const error = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const stop = vi.fn(async () => {
      throw new Error('disconnect failed');
    });
    onShutdown(stop);
    const added = {
      int: process.listeners('SIGINT').filter((l) => !before.int.includes(l)),
      term: process.listeners('SIGTERM').filter((l) => !before.term.includes(l)),
    };
    try {
      expect(added.int).toHaveLength(1);
      expect(added.term).toHaveLength(1);
      added.term[0]!('SIGTERM');
      added.int[0]!('SIGINT');
      await vi.waitFor(() => expect(exit).toHaveBeenCalledWith(0));
      expect(stop).toHaveBeenCalledTimes(1);
      expect(error).toHaveBeenCalledWith('shutdown error:', expect.any(Error));
    } finally {
      for (const l of added.int) process.off('SIGINT', l);
      for (const l of added.term) process.off('SIGTERM', l);
      exit.mockRestore();
      error.mockRestore();
    }
  });
});

describe('command-line modules', () => {
  it('the Kafka topics CLI prints its usage for an unknown command', async () => {
    const run = await runModule('../src/kafka/cli.js', ['delete-everything']);
    expect(run.code).toBe(2);
    expect(run.err).toBe('usage: cli.js create-topics');
  });

  it('the Kafka topics CLI reports a bad setting as an error', async () => {
    const run = await runModule('../src/kafka/cli.js', ['create-topics'], { KAFKA_BOOTSTRAP_SERVERS: ' , ' });
    expect(run.code).toBe(1);
    expect(run.err).toBe('KAFKA_BOOTSTRAP_SERVERS must list at least one broker');
  });

  it('the database CLI needs DATABASE_URL', async () => {
    const run = await runModule('../src/db/cli.js', ['list'], { DATABASE_URL: undefined });
    expect(run.code).toBe(2);
    expect(run.err).toBe('DATABASE_URL is not set');
  });
});
