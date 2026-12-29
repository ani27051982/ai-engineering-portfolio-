// Author: Animesh Kumar Dubey

/** Read tools over the synthetic data, plus the one write tool (dry run by default). */
import { createHash } from 'node:crypto';
import { z } from 'zod';
import { DATA_ANCHOR, RUNBOOKS, SERVICE_STATUS, SERVICES, type ServiceName } from '../data/fixtures.js';
import { defineTool, ToolError } from './types.js';

const service = z.enum(SERVICES).describe('Service name');

// ---------------------------------------------------------------- search_runbooks

function tokens(text: string): string[] {
  return text.toLowerCase().match(/[a-z0-9]+/g) ?? [];
}

export const searchRunbooks = defineTool({
  name: 'search_runbooks',
  title: 'Search runbooks',
  description:
    'Keyword search over the operations runbooks. Scores title matches 3, tag matches 2 and summary or step matches 1 per query word.',
  scope: 'runbooks:read',
  annotations: { readOnlyHint: true, openWorldHint: false },
  input: z
    .object({
      query: z.string().trim().min(2).max(200).describe('Words to look for, for example "latency rollback"'),
      service: service.optional(),
      limit: z.number().int().min(1).max(10).default(5),
    })
    .strict(),
  output: z.object({
    query: z.string(),
    total_matches: z.number().int(),
    results: z.array(
      z.object({
        id: z.string(),
        uri: z.string(),
        title: z.string(),
        score: z.number(),
        summary: z.string(),
        services: z.array(z.string()),
      }),
    ),
  }),
  async run({ query, service: svc, limit }) {
    const words = [...new Set(tokens(query))];
    const scored = RUNBOOKS.filter((rb) => !svc || rb.services.includes(svc))
      .map((rb) => {
        const title = new Set(tokens(rb.title));
        const tags = new Set(rb.tags.flatMap(tokens));
        const body = new Set(tokens(`${rb.summary} ${rb.steps.join(' ')}`));
        const score = words.reduce(
          (s, w) => s + (title.has(w) ? 3 : 0) + (tags.has(w) ? 2 : 0) + (body.has(w) ? 1 : 0),
          0,
        );
        return { rb, score };
      })
      .filter((x) => x.score > 0)
      .sort((a, b) => b.score - a.score || a.rb.id.localeCompare(b.rb.id));
    return {
      query,
      total_matches: scored.length,
      results: scored.slice(0, limit).map(({ rb, score }) => ({
        id: rb.id,
        uri: `runbook://${rb.id}`,
        title: rb.title,
        score,
        summary: rb.summary,
        services: rb.services,
      })),
    };
  },
});

// ---------------------------------------------------------------- get_service_status

export const getServiceStatus = defineTool({
  name: 'get_service_status',
  title: 'Get service status',
  description: 'Current status, version, last deploy, open incidents and dependencies of one service.',
  scope: 'status:read',
  annotations: { readOnlyHint: true, openWorldHint: false },
  input: z.object({ service }).strict(),
  output: z.object({
    service: z.string(),
    status: z.enum(['operational', 'degraded', 'outage']),
    owner_team: z.string(),
    version: z.string(),
    last_deploy: z.string(),
    open_incidents: z.array(z.string()),
    dependencies: z.array(z.string()),
    as_of: z.string(),
  }),
  async run({ service: svc }) {
    return { ...SERVICE_STATUS[svc], as_of: DATA_ANCHOR.toISOString() };
  },
});

// ---------------------------------------------------------------- query_metrics

export const METRICS = {
  latency_p95_ms: { unit: 'ms', base: 180, noise: 25 },
  error_rate_pct: { unit: 'percent', base: 0.4, noise: 0.15 },
  requests_per_sec: { unit: 'req/s', base: 220, noise: 30 },
  cpu_pct: { unit: 'percent', base: 42, noise: 6 },
} as const;
type MetricName = keyof typeof METRICS;
const MAX_POINTS = 120;

/** One step of mulberry32, a small seeded generator: a number from 0 to 1 that depends only on the seed. */
function noise(seed: number): number {
  const a = (seed + 0x6d2b79f5) >>> 0;
  let t = Math.imul(a ^ (a >>> 15), a | 1);
  t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
}

function round(v: number, digits = 2): number {
  const f = 10 ** digits;
  return Math.round(v * f) / f;
}

/** Synthetic value at minute offset m before the anchor, the same in every window. route-planner shows the INC-2041 spike. */
function sample(svc: ServiceName, metric: MetricName, minutesBeforeAnchor: number, seed: number): number {
  const spec = METRICS[metric];
  const daily = 1 + 0.15 * Math.sin(((24 * 60 - minutesBeforeAnchor) / (24 * 60)) * 2 * Math.PI);
  let v = spec.base * daily + (noise(seed ^ minutesBeforeAnchor) - 0.5) * 2 * spec.noise;
  if (svc === 'route-planner' && minutesBeforeAnchor >= 16 && minutesBeforeAnchor <= 44) {
    if (metric === 'latency_p95_ms') v *= 11;
    if (metric === 'error_rate_pct') v *= 6;
    if (metric === 'cpu_pct') v *= 1.6;
  }
  return Math.max(0, v);
}

export function computeStats(values: number[]): { min: number; max: number; mean: number; p95: number; last: number; change_pct: number } {
  if (values.length === 0) throw new Error('no values');
  const sorted = [...values].sort((a, b) => a - b);
  const p95 = sorted[Math.min(sorted.length - 1, Math.ceil(0.95 * sorted.length) - 1)] ?? 0;
  const first = values[0] ?? 0;
  const last = values.at(-1) ?? 0;
  return {
    min: round(sorted[0] ?? 0),
    max: round(sorted.at(-1) ?? 0),
    mean: round(values.reduce((s, v) => s + v, 0) / values.length),
    p95: round(p95),
    last: round(last),
    change_pct: first === 0 ? 0 : round(((last - first) / first) * 100, 1),
  };
}

export const queryMetrics = defineTool({
  name: 'query_metrics',
  title: 'Query metrics',
  description: `Synthetic time series for one service and metric, with min, max, mean, p95, last and change. At most ${MAX_POINTS} points per call.`,
  scope: 'metrics:read',
  annotations: { readOnlyHint: true, openWorldHint: false },
  input: z
    .object({
      service,
      metric: z.enum(Object.keys(METRICS) as [MetricName, ...MetricName[]]),
      window_minutes: z.number().int().min(5).max(1440).default(60),
      step_minutes: z.number().int().min(1).max(60).default(5),
    })
    .strict()
    // The points at both ends of the window count.
    .refine((a) => Math.floor(a.window_minutes / a.step_minutes) + 1 <= MAX_POINTS, {
      message: `window_minutes / step_minutes must be below ${MAX_POINTS} (at most ${MAX_POINTS} points)`,
      path: ['step_minutes'],
    }),
  output: z.object({
    service: z.string(),
    metric: z.string(),
    unit: z.string(),
    window_minutes: z.number(),
    step_minutes: z.number(),
    points: z.array(z.object({ t: z.string(), v: z.number() })),
    stats: z.object({
      min: z.number(),
      max: z.number(),
      mean: z.number(),
      p95: z.number(),
      last: z.number(),
      change_pct: z.number(),
    }),
  }),
  async run({ service: svc, metric, window_minutes, step_minutes }) {
    const seed = createHash('sha256').update(`${svc}:${metric}`).digest().readUInt32BE(0);
    const points: { t: string; v: number }[] = [];
    for (let m = window_minutes; m >= 0; m -= step_minutes) {
      const v = sample(svc, metric, m, seed);
      points.push({ t: new Date(DATA_ANCHOR.getTime() - m * 60_000).toISOString(), v: round(v) });
    }
    return {
      service: svc,
      metric,
      unit: METRICS[metric].unit,
      window_minutes,
      step_minutes,
      points,
      stats: computeStats(points.map((p) => p.v)),
    };
  },
});

// ---------------------------------------------------------------- create_incident_ticket

/** Text the ticket table can hold: no NUL character and no half of a surrogate pair. */
const storable = (text: string): boolean => !/[\0\p{Surrogate}]/u.test(text);

const ticketInput = z
  .object({
    service,
    severity: z.enum(['sev1', 'sev2', 'sev3', 'sev4']),
    title: z
      .string()
      .trim()
      .min(5)
      .max(120)
      .refine((t) => [...t].length >= 5, 'at least 5 characters') // an emoji is one, as in the table's check
      .refine(storable, 'contains a character that cannot be stored'),
    description: z.string().max(2000).refine(storable, 'contains a character that cannot be stored').default(''),
    reporter_email: z.email().max(254),
    dry_run: z.boolean().default(true),
  })
  .strict();

const ticketDraft = z.object({
  service: z.string(),
  severity: z.string(),
  title: z.string(),
  description: z.string(),
  created_by: z.string(),
});

const ticketAnnotations = { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false };

function draftOf(args: z.output<typeof ticketInput>, clientId: string) {
  return {
    service: args.service,
    severity: args.severity,
    title: args.title,
    description: args.description,
    created_by: clientId,
  };
}

/** Default mode: creates the ticket synchronously in the in-memory store. */
export const createIncidentTicket = defineTool({
  name: 'create_incident_ticket',
  title: 'Create incident ticket',
  description:
    'Opens a ticket in the incident tracker. dry_run defaults to true and only returns the ticket that would be created; pass dry_run false to create it.',
  scope: 'incidents:write',
  sensitiveFields: ['reporter_email'],
  annotations: ticketAnnotations,
  input: ticketInput,
  output: z.object({
    dry_run: z.boolean(),
    ticket_id: z.string().nullable(),
    ticket: ticketDraft,
  }),
  async run(args, ctx) {
    const draft = draftOf(args, ctx.principal.clientId);
    if (args.dry_run) return { dry_run: true, ticket_id: null, ticket: draft };
    const ticket = await ctx.tickets.create(draft);
    return { dry_run: false, ticket_id: ticket.id, ticket: draft };
  },
});

/**
 * Kafka mode: with dry_run false the request is published as an incident.requested command and the
 * ticket worker creates the ticket. The result carries a request id for get_ticket_request.
 */
export const createIncidentTicketQueued = defineTool({
  name: 'create_incident_ticket',
  title: 'Create incident ticket',
  description:
    'Requests a ticket in the incident tracker. dry_run defaults to true and only returns the ticket that would be created. ' +
    'With dry_run false the request is queued for the ticket worker and a request_id is returned; call get_ticket_request with it for the ticket id.',
  scope: 'incidents:write',
  sensitiveFields: ['reporter_email'],
  annotations: ticketAnnotations,
  input: ticketInput,
  output: z.object({
    dry_run: z.boolean(),
    ticket_id: z.string().nullable(),
    ticket: ticketDraft,
    status: z.enum(['dry_run', 'queued']),
    request_id: z.string().nullable(),
  }),
  async run(args, ctx) {
    const draft = draftOf(args, ctx.principal.clientId);
    if (args.dry_run) return { dry_run: true, ticket_id: null, ticket: draft, status: 'dry_run' as const, request_id: null };
    if (!ctx.incidents) throw new ToolError('queue_unavailable', 'The incident queue is not configured');
    const cmd = await ctx.incidents.submit(draft);
    return { dry_run: false, ticket_id: null, ticket: draft, status: 'queued' as const, request_id: cmd.request_id };
  },
});

// ---------------------------------------------------------------- get_ticket_request

export const getTicketRequest = defineTool({
  name: 'get_ticket_request',
  title: 'Get ticket request',
  description:
    'Status of a ticket request made with create_incident_ticket (dry_run false): queued, created (with the ticket id), failed, or publish_failed. Only the client that made the request can read it.',
  scope: 'incidents:read',
  annotations: { readOnlyHint: true, openWorldHint: false },
  input: z.object({ request_id: z.string().regex(/^req-[0-9a-f-]{36}$/, 'format req-<uuid>') }).strict(),
  output: z.object({
    request_id: z.string(),
    status: z.enum(['publish_failed', 'queued', 'created', 'failed']),
    service: z.string(),
    severity: z.string(),
    title: z.string(),
    requested_at: z.string(),
    ticket_id: z.string().nullable(),
    error: z.string().nullable(),
    updated_at: z.string(),
  }),
  async run({ request_id }, ctx) {
    const view = await ctx.incidents?.get(request_id);
    // Another client's request reads as unknown, like a hidden tool.
    if (!view || view.requested_by !== ctx.principal.clientId) throw new ToolError('not_found', `no ticket request ${request_id} for this client`);
    const { requested_by: _owner, ...rest } = view;
    return rest;
  },
});
