// Author: Animesh Kumar Dubey

/** Injectable time source, so tests and the evaluation control time. */
export interface Clock {
  now(): Date;
}

export const systemClock: Clock = { now: () => new Date() };

export class ManualClock implements Clock {
  private current: number;
  constructor(start: string | number = "2026-12-01T12:00:00.000Z") {
    this.current = typeof start === "number" ? start : Date.parse(start);
  }
  now(): Date {
    return new Date(this.current);
  }
  advance(ms: number): void {
    this.current += ms;
  }
}

export function sleep(ms: number): Promise<void> {
  return ms <= 0 ? Promise.resolve() : new Promise((resolve) => setTimeout(resolve, ms));
}

export const DAY_MS = 86_400_000;

export function daysBetween(from: string | Date, to: string | Date): number {
  return Math.floor((new Date(to).getTime() - new Date(from).getTime()) / DAY_MS);
}

/**
 * The store's business clock: BUSINESS_DATE plus the real time elapsed since the process started.
 * The synthetic orders are dated relative to BUSINESS_DATE, so return windows and delays read the
 * same on every machine.
 */
export function businessClock(businessDate: string, real: () => number = Date.now): Clock {
  const started = real();
  const base = Date.parse(businessDate);
  return { now: () => new Date(base + (real() - started)) };
}
