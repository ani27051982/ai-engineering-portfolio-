// Tests for the Server-Sent Events parser and the streaming of a chat message's
// agent events.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { server, sseResponse } from '../test/server';
import { ApiError } from './client';
import { parseSse, streamMessage } from './sse';
import type { AgentEvent } from './types';

describe('parseSse', () => {
  it('returns complete events and keeps the unfinished rest', () => {
    const { events, rest } = parseSse(
      'event: token\ndata: {"type":"token","text":"Hi"}\n\ndata: {"type":"to',
    );
    expect(events).toEqual([{ type: 'token', text: 'Hi' }]);
    expect(rest).toBe('data: {"type":"to');
  });

  it('skips comments, empty blocks and malformed frames, and accepts CRLF', () => {
    const { events } = parseSse(
      ': ping\r\n\r\ndata: not json\r\n\r\ndata: {"type":"done","status":"resolved","turn":1}\r\n\r\n',
    );
    expect(events).toEqual([{ type: 'done', status: 'resolved', turn: 1 }]);
  });
});

describe('streamMessage', () => {
  it('posts the message and delivers every event of a chunked stream in order', async () => {
    const sent: AgentEvent[] = [
      { type: 'agent', agent: 'technical', label: 'Technical support agent' },
      {
        type: 'tool.call',
        agent: 'technical',
        tool: 'search_help_center',
        args: { query: 'pair' },
      },
      { type: 'token', text: 'Hold the button ' },
      { type: 'token', text: 'for five seconds.' },
      { type: 'done', status: 'resolved', turn: 1 },
    ];
    let request: { accept: string | null; body: unknown } | undefined;
    server.use(
      http.post('/api/conversations/:id/messages', async ({ request: r }) => {
        request = { accept: r.headers.get('accept'), body: await r.json() };
        return sseResponse(sent, 11);
      }),
    );
    const got: AgentEvent[] = [];
    await streamMessage('conv_1', 'My earbuds will not pair', (e) => got.push(e), {
      clientMessageId: 'c-1',
    });
    expect(got).toEqual(sent);
    expect(request).toEqual({
      accept: 'text/event-stream',
      body: { text: 'My earbuds will not pair', client_message_id: 'c-1' },
    });
  });

  it('throws the API error for a refused message', async () => {
    server.use(
      http.post('/api/conversations/:id/messages', () =>
        HttpResponse.json({ error: 'too many messages; try again in 30 s' }, { status: 429 }),
      ),
    );
    const err = await streamMessage('conv_1', 'hi', () => undefined).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({ status: 429, message: 'too many messages; try again in 30 s' });
  });
});
