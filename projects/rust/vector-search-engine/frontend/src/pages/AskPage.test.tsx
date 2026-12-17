// Tests for the ask page: a streamed cited answer, a refusal with its reason
// and an API error.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { done, refused, retrieval, sentence, sseBody } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server, sseResponse } from '../test/server';

describe('AskPage', () => {
  it('streams a cited answer with support, sources and the stand-in notice', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/collections/larkspur/ask/stream', async ({ request }) => {
        body = await request.json();
        return sseResponse(
          sseBody([
            ['retrieval', retrieval],
            ['sentence', sentence],
            ['done', done],
          ]),
        );
      }),
    );
    const { user } = renderApp('/ask?collection=larkspur');
    await screen.findByRole('option', { name: /larkspur/ });
    expect(screen.queryByRole('option', { name: /vecs/ })).not.toBeInTheDocument();
    await user.type(screen.getByLabelText('Question'), 'How long are automatic snapshots kept?');
    await user.type(screen.getByLabelText('Min support'), '0.4');
    await user.click(screen.getByRole('button', { name: 'Ask' }));

    const answer = await screen.findByRole('article', { name: 'Answer' });
    expect(
      await within(answer).findByText('Automatic snapshots are kept for 35 days. [1]'),
    ).toBeInTheDocument();
    expect(await within(answer).findByText('generator extractive-stand-in')).toBeInTheDocument();
    expect(within(answer).getByText('support 1.00 / min 0.50')).toBeInTheDocument();
    expect(within(answer).getByText('cache miss')).toBeInTheDocument();
    expect(screen.getAllByText('cited')).toHaveLength(1);
    expect(screen.getByText(/copies cited sentences from the sources/)).toBeInTheDocument();
    expect(body).toEqual({
      question: 'How long are automatic snapshots kept?',
      k: 5,
      min_support: 0.4,
    });
  });

  it('shows a refusal with its reason', async () => {
    server.use(
      http.post('/api/v1/collections/larkspur/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', { ...retrieval, support: 0 }],
            ['done', refused],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/ask?collection=larkspur');
    await screen.findByRole('option', { name: /larkspur/ });
    await user.type(screen.getByLabelText('Question'), 'What is the capital of Peru?');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByText('refused')).toBeInTheDocument();
    expect(
      screen.getByText('I cannot answer that from the documents in this collection.'),
    ).toBeInTheDocument();
    expect(
      screen.getByText('Reason: support -0.000 is below min_support 0.50'),
    ).toBeInTheDocument();
  });

  it('reports an API error before the stream starts', async () => {
    server.use(
      http.post('/api/v1/collections/larkspur/ask/stream', () =>
        HttpResponse.json(
          { error: { code: 'rate_limited', message: 'rate limit exceeded' } },
          { status: 429 },
        ),
      ),
    );
    const { user } = renderApp('/ask?collection=larkspur');
    await screen.findByRole('option', { name: /larkspur/ });
    await user.type(screen.getByLabelText('Question'), 'Anything?');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('rate limit exceeded');
  });
});
