// Chat state reducer that folds the streamed ask events into conversation
// turns, plus cited sources.
//
// Author: Animesh Kumar Dubey

import type { AskEvent, AskRequest, CitationsEvent, DoneEvent, RetrievalEvent } from '../api/types';

export type TurnStatus = 'streaming' | 'done' | 'error' | 'cancelled';

export interface Turn {
  id: string;
  request: AskRequest;
  status: TurnStatus;
  /** Text released by the citation gate so far (token events). */
  answer: string;
  retrieval?: RetrievalEvent;
  citations?: CitationsEvent;
  done?: DoneEvent;
  error?: string;
  startedAt: number;
  firstTokenMs?: number;
  totalMs?: number;
}

export type ChatAction =
  | { type: 'start'; id: string; request: AskRequest; at: number }
  | { type: 'event'; id: string; event: AskEvent; at: number }
  | { type: 'fail'; id: string; error: string; at: number }
  | { type: 'cancel'; id: string; at: number }
  | { type: 'clear' };

function update(turns: Turn[], id: string, fn: (t: Turn) => Turn): Turn[] {
  return turns.map((t) => (t.id === id ? fn(t) : t));
}

/** Folds the ask stream (retrieval, token..., citations, done) into the conversation. */
export function chatReducer(turns: Turn[], action: ChatAction): Turn[] {
  switch (action.type) {
    case 'start':
      return [
        ...turns,
        {
          id: action.id,
          request: action.request,
          status: 'streaming',
          answer: '',
          startedAt: action.at,
        },
      ];
    case 'clear':
      return [];
    case 'fail':
      return update(turns, action.id, (t) =>
        t.status === 'streaming'
          ? { ...t, status: 'error', error: action.error, totalMs: action.at - t.startedAt }
          : t,
      );
    case 'cancel':
      return update(turns, action.id, (t) =>
        t.status === 'streaming'
          ? { ...t, status: 'cancelled', totalMs: action.at - t.startedAt }
          : t,
      );
    case 'event': {
      const ev = action.event;
      return update(turns, action.id, (t) => {
        switch (ev.type) {
          case 'retrieval':
            return { ...t, retrieval: ev.data };
          case 'token':
            return {
              ...t,
              answer: t.answer + ev.data.text,
              firstTokenMs: t.firstTokenMs ?? action.at - t.startedAt,
            };
          case 'citations':
            // The gate's final answer is authoritative (it equals the streamed tokens).
            return { ...t, citations: ev.data, answer: ev.data.answer || t.answer };
          case 'done':
            return { ...t, done: ev.data, status: 'done', totalMs: action.at - t.startedAt };
          case 'error':
            return {
              ...t,
              status: 'error',
              error: ev.data.error,
              totalMs: action.at - t.startedAt,
            };
        }
      });
    }
  }
}

/** Source numbers that the final answer cites. */
export function citedNumbers(t: Turn): Set<number> {
  return new Set((t.citations?.citations ?? []).map((c) => c.n));
}
