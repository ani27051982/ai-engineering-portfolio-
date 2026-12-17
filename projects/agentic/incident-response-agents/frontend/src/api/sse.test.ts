// Tests for the server-sent events parser: chunked input, CRLF, multi-line data
// and split UTF-8 bytes.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { readEventStream, SseParser, type SseMessage } from './sse';

describe('SseParser', () => {
  it('parses events split across arbitrary chunks', () => {
    const p = new SseParser();
    const body =
      'id: 1\nevent: token\ndata: {"text":"Hel"}\n\nid: 2\nevent: token\ndata: {"text":"lo"}\n\n';
    const out: SseMessage[] = [];
    for (let i = 0; i < body.length; i += 5) out.push(...p.push(body.slice(i, i + 5)));
    expect(out).toEqual([
      { event: 'token', data: '{"text":"Hel"}', id: '1' },
      { event: 'token', data: '{"text":"lo"}', id: '2' },
    ]);
  });

  it('handles CRLF line endings, comments and the default event name', () => {
    const p = new SseParser();
    expect(p.push(': keep-alive\r\n\r\ndata: plain\r\n\r\n')).toEqual([
      { event: 'message', data: 'plain' },
    ]);
  });

  it('joins multi-line data with newlines and strips one leading space only', () => {
    const p = new SseParser();
    expect(p.push('event: x\ndata:  a\ndata:b\n\n')).toEqual([{ event: 'x', data: ' a\nb' }]);
  });

  it('flushes a final event without a trailing blank line', () => {
    const p = new SseParser();
    expect(p.push('event: done\ndata: {}')).toEqual([]);
    expect(p.end()).toEqual([{ event: 'done', data: '{}' }]);
  });

  it('ignores an event name with no data', () => {
    const p = new SseParser();
    expect(p.push('event: ping\n\nevent: real\ndata: 1\n\n')).toEqual([
      { event: 'real', data: '1' },
    ]);
  });
});

describe('readEventStream', () => {
  it('reads a streamed body, including multi-byte characters split between chunks', async () => {
    const bytes = new TextEncoder().encode('event: token\ndata: {"text":"Grüße"}\n\n');
    const stream = new ReadableStream<Uint8Array>({
      start(c) {
        for (const b of bytes) c.enqueue(new Uint8Array([b]));
        c.close();
      },
    });
    const seen: SseMessage[] = [];
    await readEventStream(new Response(stream), (m) => seen.push(m));
    expect(seen).toEqual([{ event: 'token', data: '{"text":"Grüße"}' }]);
  });
});
