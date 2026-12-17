// Tests for the trace explorer and the trace detail page: filters, the span
// waterfall, the evaluator results per span and an unknown trace.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';

describe('TracesPage', () => {
  it('lists traces and filters by status', async () => {
    const { user } = renderApp('/traces');
    expect(await screen.findByText('agent support-bot')).toBeInTheDocument();
    expect(screen.getByText('2 traces')).toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText('Status'), 'ERROR');
    await user.click(screen.getByRole('button', { name: 'Apply filters' }));
    expect(await screen.findByText('1 traces')).toBeInTheDocument();
    expect(screen.queryByText('agent support-bot')).not.toBeInTheDocument();
  });

  it('opens a trace with its waterfall and the evaluator verdicts', async () => {
    const { user } = renderApp('/traces');
    await user.click(await screen.findByRole('link', { name: 'agent support-bot' }));
    const waterfall = await screen.findByRole('list', { name: 'Span waterfall' });
    expect(within(waterfall).getAllByRole('listitem')).toHaveLength(3);
    // The LLM span starts 23 ms into a 1476 ms trace and lasts 1448 ms.
    const bar = screen.getByTestId('bar-23f13c53835a8d4e');
    expect(bar.style.left).toBe('1.56%');
    expect(bar.style.width).toBe('98.1%');
    expect(screen.getByText('1 eval failed')).toBeInTheDocument();
    // The evaluated LLM span is selected first.
    expect(screen.getByText('Evaluators: chat standin-pro')).toBeInTheDocument();
    expect(screen.getByText('judge score 2 below 4')).toBeInTheDocument();
    expect(screen.getByText('fail')).toBeInTheDocument();
  });

  it('shows the attributes of another span when it is picked', async () => {
    const { user } = renderApp('/traces/9bc9d1f21c2af9709b6b93f146e7cda6');
    await user.click(await screen.findByRole('button', { name: /tool lookup_order/ }));
    expect(screen.getByText('Evaluators: tool lookup_order')).toBeInTheDocument();
    expect(screen.getByText('No evaluator results for this span')).toBeInTheDocument();
    expect(screen.getByText('tool.name')).toBeInTheDocument();
  });

  it('says when a trace is unknown', async () => {
    renderApp('/traces/does-not-exist');
    expect(await screen.findByText('Trace not found')).toBeInTheDocument();
  });
});
