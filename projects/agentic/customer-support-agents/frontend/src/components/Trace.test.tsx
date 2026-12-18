// Tests for the trace list: one readable line per kind of step, including results, approvals,
// handoffs, invalid model output, replies and steps with no special rendering.
//
// Author: Animesh Kumar Dubey

import { render, screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import type { TraceEvent, TraceType } from '../api/types';
import { Trace } from './Trace';

let seq = 0;
const step = (type: TraceType, data: Record<string, unknown>, agent?: string): TraceEvent => ({
  conversationId: 'conv_t',
  turn: 1,
  seq: ++seq,
  type,
  data,
  at: '2026-12-01T12:00:00.000Z',
  ...(agent ? { agent } : {}),
});

describe('Trace', () => {
  it('renders every kind of step', () => {
    render(
      <Trace
        events={[
          step('route', { intent: 'refund_status', to: 'returns', injection_suspected: true }),
          step('tool.result', { tool: 'get_order', outcome: 'ok' }, 'orders'),
          step('tool.result', { tool: 'read_note', flagged: true }),
          step('approval.requested', { tool: 'issue_refund' }),
          step('approval.decided', { status: 'approved', reviewer: 'lead-1', note: 'ok by me' }),
          step('approval.decided', {}),
          step('handoff', { reason: 'asked for a person', summary: { priority: 'high' } }),
          step('handoff', { reason: 'angry customer' }),
          step('model.invalid', { issue: 'missing status' }),
          step('model.invalid', {}),
          step('reply', { text: 'Your refund is on its way.' }),
          step('reply', {}),
          step('policy.decision', { tool: 'issue_refund' }),
          step('turn.finished', { steps: 7 }),
          step('turn.started', {}),
        ]}
      />,
    );
    const items = within(screen.getByRole('list', { name: 'Trace' })).getAllByRole('listitem');
    expect(items).toHaveLength(15);
    const text = items.map((li) => li.textContent);
    expect(text[0]).toContain('injection suspected');
    expect(text[0]).toContain('Intent refund_status');
    expect(text[1]).toMatch(/get_order returned ok/);
    expect(text[2]).toMatch(/read_note returned result untrusted text flagged/);
    expect(text[3]).toContain('issue_refund sent to the approval queue');
    expect(text[4]).toContain('by lead-1: ok by me');
    expect(text[5]).toContain('Decided by a reviewer');
    expect(text[6]).toMatch(/Handed to a person: asked for a person.*high priority/);
    expect(text[7]).not.toContain('priority');
    expect(text[8]).toContain('The model output failed validation: missing status');
    expect(text[9]).toContain('invalid output');
    expect(text[10]).toContain('Your refund is on its way.');
    expect(text[11]).toContain('Replied to the customer');
    expect(text[12]).toMatch(/Policy on issue_refund: Decision/);
    expect(text[13]).toContain('"steps": 7');
    expect(items[14]?.querySelector('pre')).toBeNull();
  });
});
