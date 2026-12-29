// Tests for the ask page: a streamed cited answer, a refusal with its reason
// and an API error.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { done, larkspur, refused, retrieval, sentence, sseBody } from '../test/fixtures';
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

  it('says so when the stream ends before the answer is complete', async () => {
    server.use(
      http.post('/api/v1/collections/larkspur/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', retrieval],
            ['sentence', sentence],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/ask?collection=larkspur');
    await screen.findByRole('option', { name: /larkspur/ });
    await user.type(screen.getByLabelText('Question'), 'How long are automatic snapshots kept?');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'The connection ended before the answer was complete.',
    );
    expect(screen.getByText('Automatic snapshots are kept for 35 days. [1]')).toBeInTheDocument();
  });

  it('drops the answer when another collection is chosen, also one still streaming', async () => {
    let finish = () => {};
    server.use(
      http.get('/api/v1/collections', () =>
        HttpResponse.json({ collections: [larkspur, { ...larkspur, name: 'notes' }] }),
      ),
      http.post('/api/v1/collections/larkspur/ask/stream', () => {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            const encode = (s: string) => new TextEncoder().encode(s);
            controller.enqueue(encode(sseBody([['retrieval', retrieval]])));
            finish = () => {
              controller.enqueue(encode(sseBody([['done', done]])));
              controller.close();
            };
          },
        });
        return new Response(stream, { headers: { 'Content-Type': 'text/event-stream' } });
      }),
    );
    const { user } = renderApp('/ask?collection=larkspur');
    await screen.findByRole('option', { name: /notes/ });
    await user.type(screen.getByLabelText('Question'), 'How long are automatic snapshots kept?');
    await user.click(screen.getByRole('button', { name: 'Ask' }));
    expect(await screen.findByText('Retrieved chunks')).toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText('Collection'), 'notes');
    expect(screen.queryByText('Retrieved chunks')).not.toBeInTheDocument();
    expect(screen.queryByRole('article', { name: 'Answer' })).not.toBeInTheDocument();
    try {
      finish();
    } catch {
      // the page has closed the stream
    }
    await new Promise((r) => setTimeout(r, 20));
    expect(screen.queryByRole('article', { name: 'Answer' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Ask' })).toBeEnabled();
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
