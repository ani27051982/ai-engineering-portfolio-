// Notice shown when the agents run on the offline rule-based stand-in model
// instead of a language model.
//
// Author: Animesh Kumar Dubey

import { isStandIn } from '../lib/format';

/** Says plainly when the agents run on the offline stand-in rather than a language model. */
export function StandInNotice({ model }: { model: string | null | undefined }) {
  if (!isStandIn(model)) return null;
  return (
    <div className="rounded-md border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900">
      <strong className="font-semibold">Offline stand-in.</strong> The agents run on{' '}
      <code className="font-mono text-xs">{model}</code>, a deterministic rule-based model, not a
      language model, against a simulated estate. Set LLM_PROVIDER and an API key on the server for
      a real model.
    </div>
  );
}
