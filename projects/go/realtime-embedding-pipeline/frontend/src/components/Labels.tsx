// Badge components for sentiment, entity kind, category and the source of an
// entity's enrichment.
//
// Author: Animesh Kumar Dubey

import { Badge, type Tone } from './ui';

const sentimentTone: Record<string, Tone> = {
  negative: 'red',
  neutral: 'neutral',
  positive: 'green',
};

export function SentimentBadge({ sentiment }: { sentiment?: string | undefined }) {
  if (!sentiment) return null;
  return <Badge tone={sentimentTone[sentiment] ?? 'neutral'}>{sentiment}</Badge>;
}

export function KindBadge({ kind }: { kind: string }) {
  return <Badge tone={kind === 'article' ? 'purple' : 'blue'}>{kind}</Badge>;
}

export function CategoryBadge({ category }: { category?: string | undefined }) {
  if (!category) return null;
  return <Badge>{category}</Badge>;
}

/** Where the enrichment came from: a model, the stand-in, or the stand-in after a model failure. */
export function EnrichmentBadge({
  source,
  model,
}: {
  source?: string | undefined;
  model?: string | undefined;
}) {
  if (!source || source === 'none') return null;
  const label =
    source === 'llm'
      ? 'LLM enrichment'
      : source === 'fallback'
        ? 'fallback enrichment'
        : 'stand-in enrichment';
  const tone: Tone = source === 'llm' ? 'blue' : source === 'fallback' ? 'amber' : 'neutral';
  return (
    <Badge tone={tone} title={model}>
      {label}
    </Badge>
  );
}
