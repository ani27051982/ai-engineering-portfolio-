// Author: Animesh Kumar Dubey

/** Shared, short-lived state: Redis when REDIS_URL is set, process memory otherwise. */
import type { AgentEvent } from "../agents/events.js";

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  resetSeconds: number;
}

export interface SessionSnapshot {
  status: string;
  activeAgent?: string;
  verified: boolean;
  turn: number;
  /** The last few transcript lines. Turns read the transcript from the store, not from here. */
  recent: { role: string; text: string }[];
}

export interface Platform {
  readonly kind: "memory" | "redis";
  /** Live agent events per conversation (typing, tokens, tool calls) for SSE streams on any replica. */
  publish(conversationId: string, event: AgentEvent): Promise<void>;
  subscribe(conversationId: string, handler: (event: AgentEvent) => void): Promise<() => Promise<void>>;
  /** One turn per conversation at a time, across API replicas and workers. Returns a token or null. */
  acquireLock(name: string, ttlMs: number): Promise<string | null>;
  /** Holds the lock for another `ttlMs`; false when it is no longer this holder's. */
  extendLock(name: string, token: string, ttlMs: number): Promise<boolean>;
  releaseLock(name: string, token: string): Promise<void>;
  /** Fixed-window counter. */
  rateLimit(key: string, limit: number, windowSeconds: number): Promise<RateLimitResult>;
  /** Gives back one count taken by rateLimit in the current window. */
  releaseRate(key: string, windowSeconds: number): Promise<void>;
  /** SET NX with a TTL: true the first time a key is claimed. */
  claimOnce(key: string, ttlSeconds: number): Promise<boolean>;
  saveSession(conversationId: string, snapshot: SessionSnapshot, ttlSeconds: number): Promise<void>;
  loadSession(conversationId: string): Promise<SessionSnapshot | undefined>;
  setTyping(conversationId: string, agent: string | null): Promise<void>;
  getTyping(conversationId: string): Promise<string | null>;
  ping(): Promise<void>;
  close(): Promise<void>;
}
