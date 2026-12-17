// React hook that subscribes to an incident's SSE trace and collects steps and
// stream state.
//
// Author: Animesh Kumar Dubey

import { useQueryClient } from '@tanstack/react-query';
import { useEffect, useState } from 'react';

import { streamTrace } from '../api/agents';
import { describeError } from '../api/client';
import type { Step } from '../api/types';

export interface StreamState {
  phase: 'connecting' | 'live' | 'ended';
  status?: string;
  error?: string;
}

interface TraceState {
  key: string;
  steps: Step[];
  stream: StreamState;
}

/**
 * Subscribes to the incident's SSE trace. `generation` restarts the subscription (after an
 * approval, when the run resumes); state from an earlier subscription is ignored.
 */
export function useTrace(incidentId: string, generation: number) {
  const qc = useQueryClient();
  const key = `${incidentId}#${String(generation)}`;
  const [state, setState] = useState<TraceState>({
    key,
    steps: [],
    stream: { phase: 'connecting' },
  });

  useEffect(() => {
    const ctrl = new AbortController();
    const update = (fn: (s: TraceState) => TraceState) => {
      setState((prev) =>
        fn(prev.key === key ? prev : { key, steps: [], stream: { phase: 'connecting' } }),
      );
    };
    const refresh = () => {
      void qc.invalidateQueries({ queryKey: ['incident', incidentId] });
      void qc.invalidateQueries({ queryKey: ['audit', incidentId] });
    };
    streamTrace(
      incidentId,
      {
        onStep: (step) => {
          update((s) => ({
            ...s,
            stream: { phase: 'live' },
            steps: s.steps.some((x) => x.seq === step.seq) ? s.steps : [...s.steps, step],
          }));
          if (step.status !== 'running') refresh();
        },
        onEnd: (status) => {
          update((s) => ({ ...s, stream: { phase: 'ended', status } }));
          refresh();
        },
      },
      ctrl.signal,
    ).catch((err: unknown) => {
      if (!ctrl.signal.aborted)
        update((s) => ({ ...s, stream: { phase: 'ended', error: describeError(err) } }));
    });
    return () => {
      ctrl.abort();
    };
  }, [incidentId, key, qc]);

  return state.key === key ? state : { key, steps: [], stream: { phase: 'connecting' as const } };
}
