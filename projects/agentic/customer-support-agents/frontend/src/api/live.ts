// Author: Animesh Kumar Dubey

/** The live event stream of one conversation, used as a signal to fetch the conversation again. */
import { API_BASE } from './client';
import type { AgentEvent } from './types';

/** The events after which the stored conversation has something new to show. */
const TYPES: AgentEvent['type'][] = [
  'turn.started',
  'tool.result',
  'approval.requested',
  'handoff',
  'reply',
  'done',
];

/**
 * Calls `onChange` after such an event, and once whenever the stream (re)connects, for what happened
 * in between. The server names its events, so a plain onmessage handler would never be called.
 * Returns a function that closes the stream.
 */
export function watchConversation(id: string, onChange: () => void): () => void {
  if (typeof EventSource === 'undefined') return () => undefined;
  const source = new EventSource(`${API_BASE}/conversations/${encodeURIComponent(id)}/events`);
  for (const type of TYPES) source.addEventListener(type, onChange);
  source.addEventListener('open', onChange);
  return () => source.close();
}
