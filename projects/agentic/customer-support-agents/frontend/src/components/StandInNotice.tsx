// Banner shown when the backend answers with the rule-based stand-in model or
// stand-in embedder.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';

import { api } from '../api/client';

/** Shown on every page while the backend answers with the rule-based stand-in instead of a model. */
export function StandInNotice() {
  const meta = useQuery({ queryKey: ['meta'], queryFn: api.meta, staleTime: 60_000 });
  if (!meta.data) return null;
  const { stand_in, model, embedder_stand_in, embedder } = meta.data;
  if (!stand_in && !embedder_stand_in) return null;
  return (
    <div
      role="note"
      className="border-b border-amber-200 bg-amber-50 px-4 py-2 text-center text-sm text-amber-900"
    >
      {stand_in ? (
        <>
          Stand-in mode: replies come from <strong>{model}</strong>, a deterministic rule-based
          stand-in, not a language model.
        </>
      ) : (
        <>Model: {model}.</>
      )}{' '}
      {embedder_stand_in && <>Help-centre search uses the {embedder} stand-in embedder.</>}
    </div>
  );
}
