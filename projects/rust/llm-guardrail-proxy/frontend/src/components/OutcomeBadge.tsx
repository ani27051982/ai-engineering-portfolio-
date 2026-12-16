import type { Outcome } from '../api/types';
import { outcomeLabel } from '../lib/format';
import { Badge, type Tone } from './ui';

const tone: Record<Outcome, Tone> = {
  allowed: 'green',
  redacted: 'blue',
  blocked: 'red',
  error: 'amber',
};

/** The outcome as words on a badge; the colour only repeats what the word says. */
export function OutcomeBadge({ outcome }: { outcome: Outcome }) {
  return <Badge tone={tone[outcome]}>{outcomeLabel[outcome]}</Badge>;
}
