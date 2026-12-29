// Tests for the customer chat page: streamed replies, stand-in label, API
// errors and pending refunds.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import type { ConversationView } from '../api/types';
import { meta } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server, sseResponse } from '../test/server';

const at = '2026-12-01T12:00:00.000Z';

function chatServer(reply: string) {
  const view: ConversationView = {
    conversation: {
      id: 'conv_new',
      status: 'open',
      channel: 'web',
      state: {
        status: 'open',
        turn: 0,
        customer: { verified: false },
        verificationAttempts: 0,
        language: 'en',
        sentiment: 'neutral',
        injectionSuspected: false,
        actionsExecuted: 0,
        goodwillCentsGiven: 0,
      },
      createdAt: at,
      updatedAt: at,
    },
    messages: [],
    typing: null,
  };
  const created: unknown[] = [];
  server.use(
    http.post('/api/conversations', async ({ request }) => {
      created.push(await request.json());
      return HttpResponse.json(view.conversation, { status: 201 });
    }),
    http.get('/api/conversations/conv_new', () => HttpResponse.json(view)),
    http.post('/api/conversations/conv_new/messages', async ({ request }) => {
      const { text } = (await request.json()) as { text: string };
      view.conversation = { ...view.conversation, status: 'resolved' };
      view.messages = [
        { id: 'm1', conversationId: 'conv_new', turn: 1, role: 'customer', text, createdAt: at },
        {
          id: 'm2',
          conversationId: 'conv_new',
          turn: 1,
          role: 'agent',
          agent: 'technical',
          text: reply,
          createdAt: at,
        },
      ];
      return sseResponse([
        { type: 'typing', agent: 'supervisor' },
        { type: 'agent', agent: 'technical', label: 'Technical support agent' },
        { type: 'tool.call', agent: 'technical', tool: 'search_help_center', args: {} },
        { type: 'token', text: reply.slice(0, 10) },
        { type: 'token', text: reply.slice(10) },
        { type: 'reply', agent: 'technical', text: reply, status: 'resolved' },
        { type: 'done', status: 'resolved', turn: 1 },
      ]);
    }),
  );
  return created;
}

describe('customer chat', () => {
  it('starts a conversation, streams the reply and names the agent that answered', async () => {
    const reply = 'Hold the pairing button for five seconds until the light blinks.';
    const created = chatServer(reply);
    const { user } = renderApp('/chat', { consoleKey: '' });
    await user.type(screen.getByLabelText('Your message'), 'My Pulse earbuds will not pair');
    await user.click(screen.getByRole('button', { name: 'Send' }));
    const chat = screen.getByRole('region', { name: 'Chat' });
    await waitFor(() => expect(within(chat).getByText(reply)).toBeInTheDocument());
    expect(within(chat).getByText('Technical support agent')).toBeInTheDocument();
    expect(within(chat).getByText('My Pulse earbuds will not pair')).toBeInTheDocument();
    expect(within(chat).getByText('resolved')).toBeInTheDocument();
    expect(created).toEqual([{}]);
    expect(sessionStorage.getItem('support.chat.conversation')).toBe('conv_new');
  });

  it('labels the stand-in on every page', async () => {
    chatServer('ok');
    renderApp('/chat', { consoleKey: '' });
    expect(await screen.findByRole('note')).toHaveTextContent(
      `Stand-in mode: replies come from ${meta.model}`,
    );
  });

  it('keeps the draft and shows the error when the API is down', async () => {
    server.use(http.post('/api/conversations', () => HttpResponse.error()));
    const { user } = renderApp('/chat', { consoleKey: '' });
    await user.type(screen.getByLabelText('Your message'), 'Where is my order?');
    await user.click(screen.getByRole('button', { name: 'Send' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The support API is not reachable');
    expect(screen.getByLabelText('Your message')).toHaveValue('Where is my order?');
  });

  it('sends a message again under the same id until its turn is done', async () => {
    chatServer('unused');
    const ids: unknown[] = [];
    let attempt = 0;
    server.use(
      http.post('/api/conversations/conv_new/messages', async ({ request }) => {
        ids.push(((await request.json()) as { client_message_id: unknown }).client_message_id);
        attempt += 1;
        if (attempt === 1) return HttpResponse.error();
        if (attempt === 2) return sseResponse([{ type: 'error', message: 'the turn failed' }]);
        return sseResponse([{ type: 'done', status: 'resolved', turn: 1 }]);
      }),
    );
    const { user } = renderApp('/chat', { consoleKey: '' });
    const input = screen.getByLabelText('Your message');
    const send = async (text?: string) => {
      const n = ids.length;
      if (text) await user.type(input, text);
      await user.click(screen.getByRole('button', { name: 'Send' }));
      await waitFor(() => expect(ids).toHaveLength(n + 1));
      await waitFor(() => expect(input).toBeEnabled());
    };
    await send('Refund my TV'); // the connection broke: the text is back in the box
    expect(input).toHaveValue('Refund my TV');
    await send();
    await send('Refund my TV');
    await send('Refund my TV');
    expect(ids[0]).toEqual(expect.any(String));
    expect(ids.slice(0, 3)).toEqual([ids[0], ids[0], ids[0]]);
    expect(ids[3]).not.toBe(ids[0]); // the turn was done, so this is a new message
  });

  it('tells the customer when a refund waits for a team lead', async () => {
    chatServer('unused');
    server.use(
      http.post('/api/conversations/conv_new/messages', () =>
        sseResponse([
          { type: 'agent', agent: 'returns', label: 'Returns and refunds agent' },
          {
            type: 'approval.requested',
            approval_id: 'apr_1',
            tool: 'issue_refund',
            amount_cents: 129_900,
          },
          { type: 'done', status: 'awaiting_approval', turn: 1 },
        ]),
      ),
    );
    const { user } = renderApp('/chat', { consoleKey: '' });
    await user.type(screen.getByLabelText('Your message'), 'Refund my TV');
    await user.click(screen.getByRole('button', { name: 'Send' }));
    expect(await screen.findByText(/needs a team lead to approve it/)).toBeInTheDocument();
  });
});
