// Author: Animesh Kumar Dubey

/** Time sources and small helpers shared by both store implementations (see src/store/). */

/** Injectable time source so tests can move time forward without sleeping. */
export interface Clock {
  now(): number;
}

export const systemClock: Clock = { now: () => Date.now() };

export class ManualClock implements Clock {
  constructor(private current = 1_700_000_000_000) {}
  now(): number {
    return this.current;
  }
  advance(ms: number): void {
    this.current += ms;
  }
  set(ms: number): void {
    this.current = Math.max(this.current, ms);
  }
}

export function json<T>(value: unknown): T {
  return JSON.parse(String(value)) as T;
}
