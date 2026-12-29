// Formatting helpers for the console: agent labels, money, dates, percentages
// and status tones.
//
// Author: Animesh Kumar Dubey

import type { ActionStatus, ApprovalStatus, ConversationStatus } from '../api/types';

export const AGENT_LABELS: Record<string, string> = {
  supervisor: 'Supervisor',
  orders: 'Orders and shipping agent',
  returns: 'Returns and refunds agent',
  technical: 'Technical support agent',
  billing: 'Billing agent',
  handoff: 'Handoff agent',
  policy: 'Policy checker',
  system: 'System',
  'support team': 'Support team',
};

export function agentLabel(agent: string | undefined): string {
  if (!agent) return 'Agent';
  return AGENT_LABELS[agent] ?? agent;
}

/** Cents to dollars; the synthetic store charges in USD. */
export function money(cents: number | undefined | null): string {
  if (cents === undefined || cents === null) return 'n/a';
  return new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(cents / 100);
}

export function dateTime(iso: string | undefined): string {
  if (!iso) return '';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString('en-US', {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
    timeZone: 'UTC',
  });
}

export function percent(ratio: number | null | undefined): string {
  if (ratio === null || ratio === undefined) return 'n/a';
  return `${(ratio * 100).toFixed(ratio === 1 || ratio === 0 ? 0 : 1)}%`;
}

export function humanize(value: string): string {
  const s = value.replace(/[._]/g, ' ');
  return s.charAt(0).toUpperCase() + s.slice(1);
}

export type Tone = 'neutral' | 'info' | 'positive' | 'warning' | 'negative';

const STATUS_TONES: Record<ConversationStatus | ActionStatus | ApprovalStatus, Tone> = {
  open: 'info',
  awaiting_customer: 'neutral',
  awaiting_approval: 'warning',
  handed_off: 'warning',
  resolved: 'positive',
  executing: 'info',
  executed: 'positive',
  pending_approval: 'warning',
  pending: 'warning',
  denied: 'negative',
  rejected: 'negative',
  approved: 'positive',
};

export function statusTone(status: string): Tone {
  return (STATUS_TONES as Record<string, Tone | undefined>)[status] ?? 'neutral';
}

/** Policy outcomes from the checker: allow, require_approval or deny. */
export function policyTone(outcome: string): Tone {
  if (outcome === 'allow') return 'positive';
  if (outcome === 'require_approval') return 'warning';
  if (outcome === 'deny') return 'negative';
  return 'neutral';
}

/** A short, customer-facing line for a tool the agent is using. */
export function toolActivity(tool: string): string {
  const lines: Record<string, string> = {
    lookup_customer: 'Checking your account',
    get_order: 'Looking up your order',
    track_shipment: 'Tracking your shipment',
    list_returns: 'Checking your returns',
    create_return: 'Creating a return',
    issue_refund: 'Preparing a refund',
    apply_store_credit: 'Applying store credit',
    search_help_center: 'Searching the help centre',
    escalate_to_human: 'Bringing in a person',
  };
  return lines[tool] ?? humanize(tool);
}
