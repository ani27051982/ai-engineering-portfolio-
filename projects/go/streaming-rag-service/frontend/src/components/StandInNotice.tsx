// Notice shown when answers come from the offline stand-ins rather than a
// language model.
//
// Author: Animesh Kumar Dubey

import { isStandIn } from '../lib/format';

/** Says plainly when answers come from the offline stand-ins rather than a language model. */
export function StandInNotice({
  generator,
  embedder,
}: {
  generator?: string | undefined;
  embedder?: string | undefined;
}) {
  const gen = isStandIn(generator);
  const emb = isStandIn(embedder);
  if (!gen && !emb) return null;
  return (
    <div className="rounded-md border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900">
      <strong className="font-semibold">Offline stand-ins in use.</strong>{' '}
      {gen && (
        <>
          Answers come from <code className="font-mono text-xs">{generator}</code>, an extractive
          generator that copies cited sentences from the sources; it is not a language model.{' '}
        </>
      )}
      {emb && (
        <>
          Vectors come from <code className="font-mono text-xs">{embedder}</code>, a hashing
          embedder. Set OPENAI_API_KEY or ANTHROPIC_API_KEY on the server for real models.
        </>
      )}
    </div>
  );
}
