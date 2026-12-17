// Notice that lists which embeddings, enrichment or answers come from offline
// stand-ins.
//
// Author: Animesh Kumar Dubey

import type { ServerInfo } from '../api/types';

/**
 * Says plainly which parts of the results come from offline stand-ins (hashing
 * embeddings, rule-based enrichment, extractive answers) rather than real models.
 */
export function StandInNotice({ info }: { info: ServerInfo }) {
  const parts: string[] = [];
  if (info.embedder_stand_in) parts.push(`embeddings (${info.embedder})`);
  if (info.enrichment_stand_in) parts.push(`enrichment (${info.enrichment_model})`);
  if (info.answer_stand_in) parts.push(`answers (${info.answer_model})`);
  if (parts.length === 0) return null;
  return (
    <p
      role="note"
      className="mb-6 rounded-md border border-amber-200 bg-amber-50 px-4 py-2 text-sm text-amber-900"
    >
      Offline stand-ins in use for {parts.join(', ')}. Scores and summaries come from deterministic
      local code, not from a language model; configure OPENAI_API_KEY or ANTHROPIC_API_KEY on the
      server for real models.
    </p>
  );
}
