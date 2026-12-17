// Formatting helpers for dates, hashes and names, plus tone maps for severity,
// status and risk and node labels.
//
// Author: Animesh Kumar Dubey

import type { RunStatus, Severity } from '../api/types';
import type { Tone } from '../components/ui';

export function formatDate(iso: string | undefined | null): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

/** "2026-03-14T10:12:00Z" -> "10:12" (the simulated clock is shown in UTC). */
export function simTime(iso: string): string {
  const m = /T(\d{2}:\d{2})/.exec(iso);
  return m?.[1] ?? iso;
}

export function shortHash(hash: string): string {
  return hash.slice(0, 12);
}

export function humanize(s: string): string {
  return s.replace(/_/g, ' ');
}

export const severityTone: Record<Severity, Tone> = {
  SEV1: 'red',
  SEV2: 'amber',
  SEV3: 'blue',
  SEV4: 'neutral',
};

export const statusTone: Record<RunStatus, Tone> = {
  running: 'blue',
  awaiting_approval: 'amber',
  mitigated: 'green',
  resolved: 'green',
  escalated: 'red',
  duplicate: 'neutral',
  failed: 'red',
};

export const riskTone = (risk: string): Tone =>
  risk === 'low' ? 'green' : risk === 'medium' ? 'amber' : risk === 'n/a' ? 'neutral' : 'red';

/** Which agent runs each graph node (agents/ and the graph in graph/). */
export const NODE_AGENT: Record<string, string> = {
  triage: 'Triage',
  investigate: 'Investigator',
  verify_hypothesis: 'Verifier',
  remediate: 'Remediator',
  verify_action: 'Policy engine',
  await_approval: 'Human approval',
  execute: 'Executor',
  check_mitigation: 'Verifier',
  communicate: 'Communicator',
  escalate: 'Escalation',
};

/** True when the model is the deterministic offline stand-in, not a language model. */
export const isStandIn = (model: string | null | undefined) => !!model && /stand-?in/i.test(model);
