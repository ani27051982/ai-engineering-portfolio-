// Author: Animesh Kumar Dubey

/**
 * Where create_incident_ticket (default mode, no Kafka) writes a ticket: memory by default (reset on
 * restart), or the incident_tickets table when DATABASE_URL is set (src/db/tickets.ts).
 */

import type { TicketRequestView } from '../events/incidents.js';

export interface Ticket {
  id: string;
  service: string;
  severity: string;
  title: string;
  description: string;
  created_by: string;
  created_at: string;
}

export interface TicketSink {
  readonly backend: 'memory' | 'postgres';
  /** The recorded outcome of an asynchronous ticket request (Postgres only; Kafka mode reads it). */
  findRequest?(requestId: string): Promise<TicketRequestView | undefined>;
  create(input: Omit<Ticket, 'id' | 'created_at'>): Ticket | Promise<Ticket>;
}

export class TicketStore implements TicketSink {
  readonly backend = 'memory' as const;
  private next = 3001;
  private readonly tickets = new Map<string, Ticket>();

  constructor(private readonly clock: () => Date = () => new Date()) {}

  create(input: Omit<Ticket, 'id' | 'created_at'>): Ticket {
    const ticket: Ticket = { id: `INC-${this.next}`, created_at: this.clock().toISOString(), ...input };
    this.next += 1;
    this.tickets.set(ticket.id, ticket);
    return ticket;
  }

  get(id: string): Ticket | undefined {
    return this.tickets.get(id);
  }

  get size(): number {
    return this.tickets.size;
  }
}
