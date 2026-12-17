// Notice saying that replies come from the offline stand-in upstream, not from
// a model.
//
// Author: Animesh Kumar Dubey

import type { ReactNode } from 'react';

/** Says plainly that replies come from the offline stand-in, not from a language model. */
export function StandInNotice({ children }: { children?: ReactNode }) {
  return (
    <div className="rounded-md border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900">
      <strong className="font-semibold">Offline stand-in.</strong> Replies come from the
      proxy&apos;s deterministic stand-in upstream, which echoes the (redacted) prompt and never
      calls a model. Set OPENAI_API_KEY or ANTHROPIC_API_KEY on the server to use real providers.{' '}
      {children}
    </div>
  );
}
