// Page listing the issue agent's cases with an outcome filter and a count of
// overruled proposals.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useSearchParams } from 'react-router';
import { api, keys } from '../api/orders';
import { DecisionCard } from '../components/DecisionCard';
import { EmptyState, ErrorState, LoadingState, PageHeader, Stat } from '../components/ui';

const FILTERS = [
  { value: undefined, label: 'All' },
  { value: 'accepted', label: 'Accepted' },
  { value: 'escalated', label: 'Escalated by guardrails' },
] as const;

export function AgentPage() {
  const [params, setParams] = useSearchParams();
  const raw = params.get('outcome');
  const outcome = raw === 'accepted' || raw === 'escalated' ? raw : undefined;
  const filter = { outcome, limit: 100 } as const;
  const decisions = useQuery({
    queryKey: keys.decisions(filter),
    queryFn: () => api.decisions(filter),
    refetchInterval: 5_000,
  });

  const list = decisions.data ?? [];
  const overruled = list.filter(
    (d) => d.decision.proposed && d.decision.proposed.action !== d.decision.action,
  ).length;

  return (
    <>
      <PageHeader
        title="Issue agent cases"
        description="Every issue the agent was asked to resolve: the model's proposal, the action the saga ran, and the guardrail reasons when code overruled the model. The model proposes; code decides."
      />
      <div role="tablist" aria-label="Filter by outcome" className="mb-4 flex flex-wrap gap-2">
        {FILTERS.map((f) => {
          const active = outcome === f.value;
          return (
            <button
              key={f.label}
              role="tab"
              aria-selected={active}
              onClick={() => {
                setParams(f.value ? { outcome: f.value } : {});
              }}
              className={`rounded-full px-3 py-1 text-sm font-medium ${active ? 'bg-blue-600 text-white' : 'bg-white text-slate-600 ring-1 ring-slate-300 hover:bg-slate-50'}`}
            >
              {f.label}
            </button>
          );
        })}
      </div>
      {decisions.isPending ? (
        <LoadingState />
      ) : decisions.isError ? (
        <ErrorState error={decisions.error} onRetry={() => void decisions.refetch()} />
      ) : list.length === 0 ? (
        <EmptyState title="No agent decisions">
          The agent runs when a step fails or an order has a customer note.
        </EmptyState>
      ) : (
        <>
          <dl className="mb-4 grid grid-cols-2 gap-4 md:grid-cols-4">
            <Stat label="Decisions shown" value={list.length} />
            <Stat
              label="Accepted"
              value={list.filter((d) => d.decision.outcome === 'accepted').length}
            />
            <Stat
              label="Escalated by guardrails"
              value={list.filter((d) => d.decision.outcome === 'escalated').length}
              tone="amber"
            />
            <Stat
              label="Proposal overruled"
              value={overruled}
              hint="action differs from the proposal"
            />
          </dl>
          <div className="space-y-3">
            {list.map((d) => (
              <DecisionCard key={d.issueId} decision={d.decision} createdAt={d.createdAt} />
            ))}
          </div>
        </>
      )}
    </>
  );
}
