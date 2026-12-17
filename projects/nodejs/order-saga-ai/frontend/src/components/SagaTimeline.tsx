// Vertical timeline of a saga log, marking commands sent, replies received and
// compensations.
//
// Author: Animesh Kumar Dubey

import type { TimelineEntry } from '../api/types';
import { formatTime } from '../lib/format';
import { isCompensation, isFailure } from '../lib/saga';
import { SagaStateBadge } from './badges';
import { Badge, JsonBlock } from './ui';

const DIRECTION: Record<TimelineEntry['direction'], { label: string; marker: string }> = {
  out: { label: 'sent', marker: 'bg-blue-600' },
  in: { label: 'received', marker: 'bg-emerald-600' },
  ignored: { label: 'ignored', marker: 'bg-slate-400' },
};

/** The saga log as a vertical timeline: commands sent, replies received, compensations marked. */
export function SagaTimeline({ entries }: { entries: TimelineEntry[] }) {
  return (
    <ol aria-label="Saga timeline" className="relative space-y-4 border-l border-slate-200 pl-6">
      {entries.map((entry, i) => {
        const compensation = isCompensation(entry);
        const failure = isFailure(entry);
        const dir = DIRECTION[entry.direction];
        return (
          <li key={`${entry.messageId}-${entry.direction}-${i}`} className="relative">
            <span
              className={`absolute top-1.5 -left-[1.95rem] h-3 w-3 rounded-full ring-4 ring-white ${
                compensation ? 'bg-violet-600' : failure ? 'bg-red-600' : dir.marker
              }`}
              aria-hidden
            />
            <div className="flex flex-wrap items-center gap-2">
              <span className="font-mono text-sm font-semibold text-slate-900">{entry.type}</span>
              <Badge
                tone={
                  entry.direction === 'out'
                    ? 'blue'
                    : entry.direction === 'in'
                      ? 'green'
                      : 'neutral'
                }
              >
                {dir.label}
              </Badge>
              {compensation && <Badge tone="violet">compensation</Badge>}
              {failure && <Badge tone="red">step failed</Badge>}
              <SagaStateBadge state={entry.state} />
              <time className="ml-auto text-xs text-slate-500 tabular-nums" dateTime={entry.at}>
                {formatTime(entry.at)}
              </time>
            </div>
            {entry.detail !== null && entry.detail !== undefined && (
              <details className="mt-1">
                <summary className="cursor-pointer text-xs text-slate-500 hover:text-slate-700">
                  Message detail
                </summary>
                <div className="mt-1">
                  <JsonBlock value={entry.detail} label={`Detail of ${entry.type}`} />
                </div>
              </details>
            )}
          </li>
        );
      })}
    </ol>
  );
}
