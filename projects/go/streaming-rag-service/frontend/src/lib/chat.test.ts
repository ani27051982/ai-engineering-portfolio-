// Tests for the chat reducer: folding stream events into turns, errors,
// cancelling and clearing.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { answer, citations, done, retrieval } from '../test/fixtures';
import { chatReducer, citedNumbers, type Turn } from './chat';

const start = (turns: Turn[] = []) =>
  chatReducer(turns, { type: 'start', id: 't1', request: { question: 'q' }, at: 100 });

describe('chatReducer', () => {
  it('folds retrieval, tokens, citations and done into one turn', () => {
    let s = start();
    s = chatReducer(s, {
      type: 'event',
      id: 't1',
      event: { type: 'retrieval', data: retrieval },
      at: 110,
    });
    s = chatReducer(s, {
      type: 'event',
      id: 't1',
      event: { type: 'token', data: { text: 'Changes ' } },
      at: 130,
    });
    s = chatReducer(s, {
      type: 'event',
      id: 't1',
      event: { type: 'token', data: { text: 'to' } },
      at: 140,
    });
    expect(s[0]).toMatchObject({ status: 'streaming', answer: 'Changes to', firstTokenMs: 30 });
    s = chatReducer(s, {
      type: 'event',
      id: 't1',
      event: { type: 'citations', data: citations },
      at: 150,
    });
    s = chatReducer(s, { type: 'event', id: 't1', event: { type: 'done', data: done }, at: 160 });
    expect(s[0]).toMatchObject({ status: 'done', answer, totalMs: 60 });
    expect(s[0] && citedNumbers(s[0])).toEqual(new Set([1]));
  });

  it('marks a stream error event as an error', () => {
    const s = chatReducer(start(), {
      type: 'event',
      id: 't1',
      event: { type: 'error', data: { error: 'the answer could not be completed' } },
      at: 120,
    });
    expect(s[0]).toMatchObject({ status: 'error', error: 'the answer could not be completed' });
  });

  it('fails only a turn that is still streaming', () => {
    const fail = { type: 'fail', id: 't1', error: 'lost', at: 130 } as const;
    const finished = chatReducer(start(), {
      type: 'event',
      id: 't1',
      event: { type: 'done', data: done },
      at: 120,
    });
    expect(chatReducer(finished, fail)[0]?.status).toBe('done');
    expect(chatReducer(start(), fail)[0]).toMatchObject({ status: 'error', error: 'lost' });
  });

  it('cancels only a turn that is still streaming', () => {
    let s = start();
    s = chatReducer(s, { type: 'event', id: 't1', event: { type: 'done', data: done }, at: 120 });
    expect(chatReducer(s, { type: 'cancel', id: 't1', at: 130 })[0]?.status).toBe('done');
    expect(chatReducer(start(), { type: 'cancel', id: 't1', at: 130 })[0]?.status).toBe(
      'cancelled',
    );
  });

  it('leaves other turns alone and clears the conversation', () => {
    const s = chatReducer(start(), {
      type: 'start',
      id: 't2',
      request: { question: 'q2' },
      at: 200,
    });
    const failed = chatReducer(s, { type: 'fail', id: 't2', error: 'boom', at: 250 });
    expect(failed.map((t) => t.status)).toEqual(['streaming', 'error']);
    expect(chatReducer(failed, { type: 'clear' })).toEqual([]);
  });
});
