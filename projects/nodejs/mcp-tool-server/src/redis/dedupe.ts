// Author: Animesh Kumar Dubey

/**
 * Fast-path dedupe for the ticket worker, in front of the Postgres unique constraint on request_id:
 *   <prefix>ticket-req:<request_id>  ->  the created ticket as JSON, SET NX EX TICKET_DEDUPE_TTL_SECONDS
 * A redelivered or duplicated command finds its ticket here without a database round trip, and the
 * worker republishes incident.created. Correctness does not depend on it: on a miss or a Redis error
 * the worker asks Postgres, where the unique constraint makes a second ticket impossible.
 */
import type { TrackedTicket } from '../events/ticketWorker.js';
import type { Redis } from './client.js';

export interface RequestDedupe {
  lookup(requestId: string): Promise<TrackedTicket | undefined>;
  remember(ticket: TrackedTicket): Promise<void>;
}

export class RedisRequestDedupe implements RequestDedupe {
  constructor(
    private readonly redis: Pick<Redis, 'get' | 'set'>,
    private readonly keyPrefix: string,
    readonly ttlSeconds: number,
  ) {}

  key(requestId: string): string {
    return `${this.keyPrefix}ticket-req:${requestId}`;
  }

  async lookup(requestId: string): Promise<TrackedTicket | undefined> {
    try {
      const raw = await this.redis.get(this.key(requestId));
      if (!raw) return undefined;
      const t = JSON.parse(raw) as TrackedTicket;
      return t.request_id === requestId && typeof t.id === 'string' ? t : undefined;
    } catch {
      return undefined;
    }
  }

  async remember(ticket: TrackedTicket): Promise<void> {
    try {
      // NX: the first worker to record a request wins; a later write never replaces it.
      await this.redis.set(this.key(ticket.request_id), JSON.stringify(ticket), 'EX', this.ttlSeconds, 'NX');
    } catch {
      // the Postgres constraint still holds
    }
  }
}
