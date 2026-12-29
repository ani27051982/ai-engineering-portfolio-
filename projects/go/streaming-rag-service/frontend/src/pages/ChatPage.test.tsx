// Tests for the chat page: streamed answers with citations, cache hits,
// refusals, errors and clearing.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { answerTokens, citations, done, retrieval, sseBody } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server, sseResponse } from '../test/server';

describe('ChatPage', () => {
  it('streams an answer with citations, sources and the request options', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/ask/stream', async ({ request }) => {
        body = await request.json();
        return sseResponse(
          sseBody([
            ['retrieval', retrieval],
            ...answerTokens(),
            ['citations', citations],
            ['done', done],
          ]),
        );
      }),
    );
    const { user } = renderApp('/chat');
    await user.selectOptions(screen.getByLabelText('Retrieval mode'), 'keyword');
    await user.selectOptions(screen.getByLabelText('Category filter'), 'engineering');
    await user.type(
      screen.getByLabelText('Question'),
      'How many approvals does a tier 1 change need?{Enter}',
    );

    expect(
      await screen.findByText(/one of them from a member of the owning team/, {
        selector: 'article p',
      }),
    ).toBeInTheDocument();
    expect(body).toMatchObject({
      question: 'How many approvals does a tier 1 change need?',
      mode: 'keyword',
      k: 5,
      filter: { metadata: { category: 'engineering' } },
    });
    expect(await screen.findByText('cache miss')).toBeInTheDocument();
    expect(screen.getByText('support 0.73')).toBeInTheDocument();
    expect(screen.getByText(/637 in \/ 26 out tokens \(estimated\)/)).toBeInTheDocument();

    const sources = screen.getByRole('complementary', { name: 'Sources' });
    expect(within(sources).getByText('Code review guidelines')).toBeInTheDocument();
    expect(within(sources).getByText('cited')).toBeInTheDocument();
    expect(within(sources).getByText('keyword #1 (15.06)')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Show source 1' }));
    expect(sources.querySelector('#source-1')).toHaveClass('border-brand-600');
  });

  it('labels a cache hit and a refusal', async () => {
    server.use(
      http.post('/api/v1/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', { ...retrieval, cached: true, support: 0 }],
            ['token', { text: 'I could not find this in the knowledge base.' }],
            [
              'citations',
              {
                answer: 'I could not find this in the knowledge base.',
                citations: [],
                dropped_sentences: null,
              },
            ],
            [
              'done',
              {
                ...done,
                refused: true,
                reason: 'support 0.000 is below MIN_SUPPORT 0.45',
                cached: true,
                cache_similarity: 0.97,
              },
            ],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/chat');
    await user.type(
      screen.getByLabelText('Question'),
      "What is the CEO's favourite colour?{Enter}",
    );
    expect(await screen.findByText('refused')).toBeInTheDocument();
    expect(screen.getByText('cache hit')).toHaveAttribute(
      'title',
      'semantic cache, similarity 0.970',
    );
    expect(screen.getByText(/Reason: support 0.000 is below MIN_SUPPORT 0.45/)).toBeInTheDocument();
  });

  it('shows sentences the citation gate held back', async () => {
    server.use(
      http.post('/api/v1/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', retrieval],
            [
              'citations',
              {
                ...citations,
                dropped_sentences: [
                  { text: 'Uncited claim.', citations: null, valid: false, issue: 'no citation' },
                ],
              },
            ],
            ['done', done],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/chat');
    await user.type(screen.getByLabelText('Question'), 'approvals?{Enter}');
    expect(await screen.findByText('1 sentence held back')).toHaveAttribute(
      'title',
      'no citation: Uncited claim.',
    );
  });

  it('shows an API error, such as a rejected key, in the turn', async () => {
    server.use(
      http.post('/api/v1/ask/stream', () =>
        HttpResponse.json({ error: 'invalid API key' }, { status: 401 }),
      ),
    );
    const { user } = renderApp('/chat');
    await user.type(screen.getByLabelText('Question'), 'anything{Enter}');
    expect(
      await screen.findByText(/invalid API key\. Set an API key in Settings\./),
    ).toBeInTheDocument();
  });

  it('shows an error event that arrives after the stream started', async () => {
    server.use(
      http.post('/api/v1/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', retrieval],
            ['error', { error: 'the answer could not be completed', request_id: 'r1' }],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/chat');
    await user.type(screen.getByLabelText('Question'), 'anything{Enter}');
    expect(await screen.findByText('the answer could not be completed')).toBeInTheDocument();
  });

  it('says so when the stream ends before the answer is complete', async () => {
    server.use(
      http.post('/api/v1/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', retrieval],
            ['token', { text: 'Changes ' }],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/chat');
    await user.type(screen.getByLabelText('Question'), 'approvals?{Enter}');
    expect(
      await screen.findByText('The connection was lost before the answer was complete.'),
    ).toBeInTheDocument();
    expect(screen.queryByText('stopped')).not.toBeInTheDocument();
    // What was released before stays readable.
    expect(screen.getByText('Changes')).toBeInTheDocument();
  });

  it('marks low support by what the server decided, not by a fixed number', async () => {
    let reason: string | undefined = 'support 0.500 is below MIN_SUPPORT 0.60';
    server.use(
      http.post('/api/v1/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', { ...retrieval, support: reason ? 0.5 : 0.3 }],
            ['done', { ...done, refused: !!reason, reason }],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/chat');
    await user.type(screen.getByLabelText('Question'), 'approvals?{Enter}');
    expect(await screen.findByText('refused')).toBeInTheDocument();
    expect(screen.getByText('support 0.50')).toHaveClass('text-amber-800');

    reason = undefined; // a server with MIN_SUPPORT 0.2
    await user.type(screen.getByLabelText('Question'), 'approvals?{Enter}');
    expect(await screen.findByText('support 0.30')).toHaveClass('text-emerald-700');
  });

  it('says that an answer was cut off by the token limit', async () => {
    const reason = 'the answer was cut off by the token limit';
    server.use(
      http.post('/api/v1/ask/stream', () =>
        sseResponse(
          sseBody([
            ['retrieval', retrieval],
            ...answerTokens(),
            ['citations', citations],
            ['done', { ...done, reason }],
          ]),
        ),
      ),
    );
    const { user } = renderApp('/chat');
    await user.type(screen.getByLabelText('Question'), 'How many approvals?{Enter}');
    expect(await screen.findByText(`Incomplete answer: ${reason}`)).toBeInTheDocument();
    expect(screen.queryByText('refused')).not.toBeInTheDocument();
  });

  it('clears the conversation', async () => {
    const { user } = renderApp('/chat');
    await user.type(screen.getByLabelText('Question'), 'approvals?{Enter}');
    await screen.findByText('cache miss');
    await user.click(screen.getByRole('button', { name: 'New conversation' }));
    await waitFor(() =>
      expect(screen.getByText('Ask anything about the knowledge base')).toBeInTheDocument(),
    );
  });
});
