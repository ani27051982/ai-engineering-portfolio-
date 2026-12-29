// React hook that subscribes to an incident's SSE trace and collects steps and
// stream state.
//
// Author: Animesh Kumar Dubey

import { useQueryClient } from '@tanstack/react-query';
import { useEffect, useState } from 'react';

import { streamTrace } from '../api/agents';
import { ApiError, describeError } from '../api/client';
import type { Step } from '../api/types';

export interface StreamState {
  phase: 'connecting' | 'live' | 'reconnecting' | 'ended';
  status?: string;
  error?: string;
  /** When the server said that the trace is over (ms since the epoch). */
  endedAt?: number;
}

interface TraceState {
  key: string;
  steps: Step[];
  stream: StreamState;
}

/** Pause before attempt 1, 2, ... to open a stream that broke off. */
const RETRY_MS = [1_000, 2_000, 5_000, 10_000];

/**
 * Subscribes to the incident's SSE trace. A stream that closes without an `end` event (an API
 * restart, the time limit of a load balancer) is opened again; the server replays the trace and
 * known steps are skipped. `generation` restarts the subscription (after an approval, when the run
 * resumes); state from an earlier subscription is ignored.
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
    let timer: ReturnType<typeof setTimeout> | undefined;
    let failures = 0;
    const update = (fn: (s: TraceState) => TraceState) => {
      setState((prev) =>
        fn(prev.key === key ? prev : { key, steps: [], stream: { phase: 'connecting' } }),
      );
    };
    const refresh = () => {
      void qc.invalidateQueries({ queryKey: ['incident', incidentId] });
      void qc.invalidateQueries({ queryKey: ['audit', incidentId] });
    };
    const again = () => {
      if (ctrl.signal.aborted) return;
      update((s) => ({ ...s, stream: { phase: 'reconnecting' } }));
      timer = setTimeout(open, RETRY_MS[Math.min(failures, RETRY_MS.length - 1)]);
      failures += 1;
    };
    function open() {
      let ended = false;
      streamTrace(
        incidentId,
        {
          onStep: (step) => {
            failures = 0;
            update((s) => ({
              ...s,
              stream: { phase: 'live' },
              steps: s.steps.some((x) => x.seq === step.seq) ? s.steps : [...s.steps, step],
            }));
            if (step.status !== 'running') refresh();
          },
          onEnd: (status) => {
            if (status === 'timeout') return; // the server's own limit; the run goes on
            ended = true;
            update((s) => ({ ...s, stream: { phase: 'ended', status, endedAt: Date.now() } }));
            refresh();
          },
        },
        ctrl.signal,
      ).then(
        () => {
          if (!ended) again();
        },
        (err: unknown) => {
          if (ctrl.signal.aborted) return;
          // a refusal (not found) stays one; anything else is the connection
          if (err instanceof ApiError && err.status >= 400 && err.status < 500)
            update((s) => ({ ...s, stream: { phase: 'ended', error: describeError(err) } }));
          else again();
        },
      );
    }
    open();
    return () => {
      ctrl.abort();
      clearTimeout(timer);
    };
  }, [incidentId, key, qc]);

  return state.key === key ? state : { key, steps: [], stream: { phase: 'connecting' as const } };
}
