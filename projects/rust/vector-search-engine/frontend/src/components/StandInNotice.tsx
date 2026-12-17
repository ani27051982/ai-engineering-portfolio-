// Notice shown when embeddings or answers come from offline stand-ins instead
// of real models.
//
// Author: Animesh Kumar Dubey

import { isStandIn } from '../lib/format';

/** Says plainly when results come from the offline stand-ins rather than real models. */
export function StandInNotice({
  embedder,
  generator,
}: {
  embedder?: string | null | undefined;
  generator?: string | null | undefined;
}) {
  const emb = isStandIn(embedder);
  const gen = isStandIn(generator);
  if (!emb && !gen) return null;
  return (
    <div className="rounded-md border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900">
      <strong className="font-semibold">Offline stand-in.</strong>{' '}
      {emb && (
        <>
          Text is embedded by <code className="font-mono text-xs">{embedder}</code>, a
          feature-hashing embedder, not a trained model.{' '}
        </>
      )}
      {gen && (
        <>
          Answers come from <code className="font-mono text-xs">{generator}</code>, which copies
          cited sentences from the sources; it is not a language model.{' '}
        </>
      )}
      Set EMBEDDINGS_PROVIDER or LLM_PROVIDER with an API key on the server for real models.
    </div>
  );
}
