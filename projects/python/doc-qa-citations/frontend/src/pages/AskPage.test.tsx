// Tests for the ask page: cited answers, refusals, mode and k options, API
// errors and offline API.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

const QUESTION = 'How many days of annual leave do full-time employees get?';

describe('Ask page', () => {
  it('answers with clickable numbered citations', async () => {
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), QUESTION);
    await user.click(screen.getByRole('button', { name: 'Ask' }));

    const text = await screen.findByTestId('answer-text');
    expect(text).toHaveTextContent('Full-time employees receive 27 days of paid annual leave');
    const citations = screen.getByRole('list', { name: 'Citations' });
    const item = within(citations).getByRole('listitem');
    expect(item).toHaveTextContent('Employee Handbook');
    expect(item).toHaveTextContent('page 3');
    expect(item).not.toHaveAttribute('data-active');

    await user.click(screen.getByRole('button', { name: 'Show citation 1' }));
    expect(item).toHaveAttribute('data-active', 'true');
    expect(screen.getByText('support 100%')).toBeInTheDocument();
    expect(screen.getByText(/request req-123/)).toHaveTextContent('cache miss');
    expect(screen.getByText('3 retrieved passages given to the generator')).toBeInTheDocument();
  });

  it('shows a refusal instead of an answer', async () => {
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), 'What is the capital of Mars?');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByText('Not found in the documents.')).toBeInTheDocument();
    expect(
      screen.getByText(/declined to answer rather than guess: support 0.000 is below/),
    ).toBeInTheDocument();
    expect(screen.queryByRole('list', { name: 'Citations' })).not.toBeInTheDocument();
    expect(screen.getByText('support 0%')).toBeInTheDocument();
  });

  it('sends the chosen retrieval mode and k; offers only the modes the API accepts', async () => {
    let sent: unknown;
    server.use(
      http.post('/api/ask', async ({ request }) => {
        sent = await request.json();
        return HttpResponse.json({
          question: 'q',
          answer: 'Not found in the documents.',
          refused: true,
          reason: null,
          support: 0,
          generator: 'extractive-stand-in',
          mode: 'bm25',
          sentences: [],
          dropped_sentences: [],
          citations: [],
          sources: [],
        });
      }),
    );
    const { user } = renderApp('/');
    const select = screen.getByLabelText('Retrieval mode');
    await screen.findByRole('option', { name: /Server default \(hybrid\)/ });
    expect(
      within(select)
        .getAllByRole('option')
        .map((o) => o.getAttribute('value')),
    ).toEqual(['', 'bm25', 'vector', 'hybrid']);
    await user.selectOptions(select, 'bm25');
    await user.type(screen.getByLabelText(/Passages/), '3');
    await user.click(screen.getByRole('button', { name: /annual leave/ }));
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    await waitFor(() => expect(sent).toEqual({ question: QUESTION, mode: 'bm25', k: 3 }));
  });

  it('shows the API error, for example a mode that needs PostgreSQL', async () => {
    server.use(
      http.post('/api/ask', () =>
        HttpResponse.json(
          { detail: 'mode pg needs PostgreSQL (DATABASE_URL); available: bm25, vector, hybrid' },
          { status: 400 },
        ),
      ),
    );
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), 'anything');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('mode pg needs PostgreSQL');
  });

  it('shows a model outage as an error, not as a refusal', async () => {
    server.use(
      http.post('/api/ask', () =>
        HttpResponse.json(
          { detail: 'the answer model is unavailable or gave no usable answer; try again later' },
          { status: 503 },
        ),
      ),
    );
    const { user } = renderApp('/');
    await user.type(screen.getByLabelText('Question'), 'How long must passwords be?');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('the answer model is unavailable');
    expect(screen.queryByText(/declined to answer/)).not.toBeInTheDocument();
  });

  it('says so when the API is offline', async () => {
    server.use(
      http.get('/api/health', () => HttpResponse.error()),
      http.post('/api/ask', () => HttpResponse.error()),
    );
    const { user } = renderApp('/');
    expect(await screen.findByText('API offline')).toBeInTheDocument();
    await user.type(screen.getByLabelText('Question'), 'anything');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('The API is offline');
    expect(alert).toHaveTextContent('make run');
  });
});
