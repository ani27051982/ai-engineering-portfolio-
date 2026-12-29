// API calls for readiness, incidents, audit logs, scenarios, alerts, approvals
// and the SSE trace stream.
//
// Author: Animesh Kumar Dubey

import { API_BASE, getJSON, request, sendJSON } from './client';
import { readEventStream } from './sse';
import type {
  AlertAccepted,
  AlertIn,
  Approval,
  ApprovalIn,
  AuditLog,
  IncidentDetail,
  IncidentPage,
  Readiness,
  Scenario,
  Step,
} from './types';

const inc = (id: string) => `/incidents/${encodeURIComponent(id)}`;

/** /readyz answers 503 with the same body when a dependency is down; both are useful here. */
export async function getReadiness(signal?: AbortSignal): Promise<Readiness> {
  const res = await fetch(`${API_BASE}/readyz`, { signal: signal ?? null });
  if (res.status !== 200 && res.status !== 503) {
    throw new Error(`readiness check failed with HTTP ${res.status}`);
  }
  return (await res.json()) as Readiness;
}

/** How many incidents one page holds. */
export const PAGE_SIZE = 200;

export function listIncidents(status?: string, signal?: AbortSignal): Promise<IncidentPage> {
  const q = new URLSearchParams({ limit: String(PAGE_SIZE) });
  if (status) q.set('status', status);
  return getJSON<IncidentPage>(`/incidents?${q.toString()}`, signal);
}

export const getIncident = (id: string, signal?: AbortSignal) =>
  getJSON<IncidentDetail>(inc(id), signal);

export const getAudit = (id: string, signal?: AbortSignal) =>
  getJSON<AuditLog>(`${inc(id)}/audit`, signal);

export async function listScenarios(signal?: AbortSignal): Promise<Scenario[]> {
  const body = await getJSON<{ scenarios: Scenario[] }>('/scenarios', signal);
  return body.scenarios;
}

export const postAlert = (alert: AlertIn) => sendJSON<AlertAccepted>('POST', '/alerts', alert);

export const decideApproval = (id: string, body: ApprovalIn) =>
  sendJSON<{ approval: Approval; resuming_run: string }>('POST', `${inc(id)}/approvals`, body);

/**
 * GET /incidents/{id}/stream: one `step` event per checkpointed node (replayed from the
 * start of the latest run), then `end` once the run settles or waits for approval. Read
 * with fetch rather than EventSource so it can be aborted cleanly and does not reconnect
 * after `end`.
 */
export async function streamTrace(
  id: string,
  handlers: { onStep: (step: Step) => void; onEnd: (status: string) => void },
  signal?: AbortSignal,
): Promise<void> {
  const res = await request(`${inc(id)}/stream`, {
    headers: { Accept: 'text/event-stream' },
    signal: signal ?? null,
  });
  await readEventStream(res, (msg) => {
    if (msg.event === 'step') handlers.onStep(JSON.parse(msg.data) as Step);
    else if (msg.event === 'end')
      handlers.onEnd((JSON.parse(msg.data) as { status: string }).status);
  });
}
