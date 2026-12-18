// Runs a command-line module (one that does its work at import time) inside the test process, so
// its lines count towards coverage: argv and environment are set for the run, console output is
// captured, process.exit is turned into an error, and everything is restored afterwards.
//
// Author: Animesh Kumar Dubey

import { vi } from 'vitest';

export interface ModuleRun {
  code: number | undefined;
  out: string;
  err: string;
}

export class ExitCalled extends Error {
  constructor(readonly code: number | undefined) {
    super(`process.exit(${code})`);
  }
}

export async function runModule(path: string, argv: string[], env: Record<string, string | undefined> = {}): Promise<ModuleRun> {
  const savedArgv = process.argv;
  const savedEnv = { ...process.env };
  const savedExitCode = process.exitCode;
  const out: string[] = [];
  const err: string[] = [];
  const capture = (sink: string[]) => (...args: unknown[]) => {
    sink.push(args.map(String).join(' '));
  };
  const spies = [
    vi.spyOn(console, 'log').mockImplementation(capture(out)),
    vi.spyOn(console, 'error').mockImplementation(capture(err)),
    vi.spyOn(console, 'warn').mockImplementation(capture(err)),
    vi.spyOn(process, 'exit').mockImplementation((code?: string | number | null) => {
      throw new ExitCalled(code === undefined || code === null ? undefined : Number(code));
    }),
  ];
  process.argv = [process.argv[0]!, path, ...argv];
  for (const [k, v] of Object.entries(env)) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  process.exitCode = undefined;
  let code: number | undefined;
  try {
    vi.resetModules();
    await import(path);
    code = process.exitCode === undefined ? undefined : Number(process.exitCode);
  } catch (e) {
    if (!(e instanceof ExitCalled)) throw e;
    code = e.code;
  } finally {
    process.argv = savedArgv;
    for (const k of Object.keys(process.env)) if (!(k in savedEnv)) delete process.env[k];
    Object.assign(process.env, savedEnv);
    process.exitCode = savedExitCode;
    for (const s of spies) s.mockRestore();
  }
  return { code, out: out.join('\n'), err: err.join('\n') };
}
