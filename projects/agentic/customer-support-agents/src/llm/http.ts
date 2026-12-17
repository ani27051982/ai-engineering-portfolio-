// JSON POST helper for model APIs with per-attempt timeouts, retries, backoff
// and Retry-After support.
//
// Author: Animesh Kumar Dubey

import type { FetchLike } from "./types.js";
import { sleep } from "../util/clock.js";

export class LlmHttpError extends Error {
  constructor(
    message: string,
    readonly status?: number,
    readonly retryable = false,
  ) {
    super(message);
  }
}

export interface RetryOptions {
  maxRetries: number;
  timeoutMs: number;
  baseDelayMs?: number;
  fetchImpl?: FetchLike;
  sleepImpl?: (ms: number) => Promise<void>;
}

const RETRYABLE = new Set([408, 409, 429, 500, 502, 503, 504, 529]);

/** Retry-After in seconds or as an HTTP date, capped at 30 s. */
export function retryAfterMs(header: string | null, now = Date.now()): number | undefined {
  if (!header) return undefined;
  const seconds = Number(header);
  if (Number.isFinite(seconds)) return Math.min(Math.max(seconds, 0) * 1000, 30_000);
  const at = Date.parse(header);
  return Number.isNaN(at) ? undefined : Math.min(Math.max(at - now, 0), 30_000);
}

/**
 * POST JSON with a timeout per attempt. Retries timeouts, network errors, 408, 409, 429 and 5xx with
 * exponential backoff (honouring Retry-After); fails fast on every other status.
 */
export async function postJson(
  url: string,
  headers: Record<string, string>,
  body: unknown,
  opts: RetryOptions,
): Promise<unknown> {
  const fetchImpl = opts.fetchImpl ?? fetch;
  const wait = opts.sleepImpl ?? sleep;
  const base = opts.baseDelayMs ?? 500;
  let lastError: LlmHttpError | undefined;
  for (let attempt = 0; attempt <= opts.maxRetries; attempt++) {
    let res: Response;
    try {
      res = await fetchImpl(url, {
        method: "POST",
        headers: { "content-type": "application/json", ...headers },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(opts.timeoutMs),
      });
    } catch (err) {
      lastError = new LlmHttpError(`request failed: ${(err as Error).name}`, undefined, true);
      if (attempt < opts.maxRetries) await wait(base * 2 ** attempt);
      continue;
    }
    if (res.ok) return await res.json();
    const retryable = RETRYABLE.has(res.status);
    lastError = new LlmHttpError(`HTTP ${res.status}`, res.status, retryable);
    if (!retryable || attempt === opts.maxRetries) break;
    await wait(retryAfterMs(res.headers.get("retry-after")) ?? base * 2 ** attempt);
  }
  throw lastError ?? new LlmHttpError("request failed");
}
