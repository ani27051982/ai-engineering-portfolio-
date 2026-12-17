// Author: Animesh Kumar Dubey

/**
 * Server-Sent Events over fetch: POST /conversations/:id/messages with Accept: text/event-stream
 * streams the turn (agent changes, tool calls, policy decisions, reply tokens). EventSource cannot
 * POST, so the stream is read and parsed here.
 */
import { API_BASE, ApiError, OFFLINE_MESSAGE, buildHeaders } from './client';
import type { AgentEvent } from './types';

/** Splits buffered SSE text into complete events; returns the parsed events and the unfinished rest. */
export function parseSse(buffer: string): { events: AgentEvent[]; rest: string } {
  const normalised = buffer.replace(/\r\n/g, '\n');
  const blocks = normalised.split('\n\n');
  const rest = blocks.pop() ?? '';
  const events: AgentEvent[] = [];
  for (const block of blocks) {
    const data = block
      .split('\n')
      .filter((line) => line.startsWith('data:'))
      .map((line) => line.slice(5).trimStart())
      .join('\n');
    if (!data) continue; // comments (": ping") and empty blocks
    try {
      events.push(JSON.parse(data) as AgentEvent);
    } catch {
      // a malformed frame is skipped rather than ending the stream
    }
  }
  return { events, rest };
}

export async function streamMessage(
  conversationId: string,
  text: string,
  onEvent: (event: AgentEvent) => void,
  opts: { clientMessageId?: string; signal?: AbortSignal } = {},
): Promise<void> {
  const headers = buildHeaders({ json: true });
  headers.set('accept', 'text/event-stream');
  let res: Response;
  try {
    res = await fetch(`${API_BASE}/conversations/${encodeURIComponent(conversationId)}/messages`, {
      method: 'POST',
      headers,
      body: JSON.stringify({
        text,
        ...(opts.clientMessageId ? { client_message_id: opts.clientMessageId } : {}),
      }),
      ...(opts.signal ? { signal: opts.signal } : {}),
    });
  } catch (err) {
    if (err instanceof DOMException && err.name === 'AbortError') throw err;
    throw new ApiError(0, OFFLINE_MESSAGE);
  }
  if (!res.ok) {
    let message = `${res.status} ${res.statusText}`.trim();
    try {
      const body = (await res.json()) as { error?: unknown };
      if (typeof body.error === 'string') message = body.error;
    } catch {
      // keep the status line
    }
    throw new ApiError(res.status, message);
  }
  if (!res.body) throw new ApiError(res.status, 'the response has no body');
  const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = '';
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += value;
    const { events, rest } = parseSse(buffer);
    buffer = rest;
    for (const event of events) onEvent(event);
  }
  const { events } = parseSse(`${buffer}\n\n`);
  for (const event of events) onEvent(event);
}
