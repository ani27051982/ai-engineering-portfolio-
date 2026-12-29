// Author: Animesh Kumar Dubey

/** Shared shape of a tool: schemas, required scope, sensitive fields and the handler. */
import type { ToolAnnotations } from '@modelcontextprotocol/sdk/types.js';
import type { z } from 'zod';
import type { Principal, Scope } from '../clients.js';
import type { IncidentRequests } from '../events/incidents.js';
import type { LlmClient } from '../llm/adapter.js';
import type { TicketSink } from './tickets.js';

export interface ToolContext {
  principal: Principal;
  llm: LlmClient;
  tickets: TicketSink;
  /** Present only in Kafka mode: the asynchronous ticket request queue. */
  incidents?: IncidentRequests;
}

/** A failure the caller should see with a stable reason code (audited as outcome "error"). */
export class ToolError extends Error {
  constructor(
    readonly reason: string,
    message: string,
    /** Extra fields of the answer, such as the id of a request that may have been accepted. */
    readonly details: Record<string, unknown> = {},
  ) {
    super(message);
    this.name = 'ToolError';
  }
}

export interface Tool {
  name: string;
  title: string;
  description: string;
  scope: Scope;
  input: z.ZodType;
  output: z.ZodType;
  /** Argument names replaced with "[REDACTED]" in the audit log. */
  sensitiveFields: ReadonlySet<string>;
  annotations: ToolAnnotations;
  /** Receives arguments already validated by `input`. */
  run(args: unknown, ctx: ToolContext): Promise<unknown>;
}

export function defineTool<I extends z.ZodType, O extends z.ZodType>(def: {
  name: string;
  title: string;
  description: string;
  scope: Scope;
  input: I;
  output: O;
  sensitiveFields?: string[];
  annotations: ToolAnnotations;
  run(args: z.output<I>, ctx: ToolContext): Promise<z.input<O>>;
}): Tool {
  return {
    ...def,
    sensitiveFields: new Set(def.sensitiveFields ?? []),
    run: (args, ctx) => def.run(args as z.output<I>, ctx),
  };
}
