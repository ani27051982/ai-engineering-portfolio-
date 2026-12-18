// Tests for the trace explorer and the trace detail page: filters, the span
// waterfall, the evaluator results per span and an unknown trace.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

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

  it('sends the route and the minimum latency and says when nothing matches', async () => {
    const asked: string[] = [];
    server.use(
      http.get('/api/v1/traces', ({ request }) => {
        asked.push(new URL(request.url).search);
        return asked.length === 1 ? undefined : HttpResponse.json({ traces: [] });
      }),
    );
    const { user } = renderApp('/traces');
    expect(await screen.findByText('2 traces')).toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText('Route'), 'rag.answer');
    await user.type(screen.getByLabelText('Min latency (ms)'), '250');
    await user.click(screen.getByRole('button', { name: 'Apply filters' }));
    expect(await screen.findByText('No traces match these filters')).toBeInTheDocument();
    const last = new URLSearchParams(asked[asked.length - 1]);
    expect(last.get('route')).toBe('rag.answer');
    expect(last.get('min_latency_ms')).toBe('250');
  });

  it('shows the API error and loads again on retry', async () => {
    let calls = 0;
    server.use(
      http.get('/api/v1/traces', () => {
        calls += 1;
        return calls === 1
          ? HttpResponse.json({ error: 'collector unavailable', status: 503 }, { status: 503 })
          : undefined;
      }),
    );
    const { user } = renderApp('/traces');
    expect(await screen.findByText(/collector unavailable/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /retry/i }));
    expect(await screen.findByText('2 traces')).toBeInTheDocument();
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
