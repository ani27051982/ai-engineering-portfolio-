// Proxy API calls and React Query hooks for stats, decisions, policies, budgets
// and dry runs.
//
// Author: Animesh Kumar Dubey

import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { getJSON, sendJSON } from './client';
import type {
  Budgets,
  Decision,
  DecisionFilters,
  DecisionPage,
  DryRun,
  DryRunRequest,
  Info,
  PolicySet,
  Readiness,
  Stats,
  UpstreamStatus,
} from './types';

/** Builds a query string from the set (non-empty) values only. */
export function queryString(params: Record<string, string | number | undefined>): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== '') q.set(k, String(v));
  }
  const s = q.toString();
  return s ? `?${s}` : '';
}

export const guardApi = {
  /** /readyz answers 503 with the same body when not ready; that is still a result here. */
  readiness: async (signal?: AbortSignal): Promise<Readiness> => {
    let res: Response;
    try {
      res = await fetch('/api/readyz', { signal: signal ?? null });
    } catch {
      throw new Error('The API is not reachable. Is the backend running?');
    }
    try {
      return (await res.json()) as Readiness;
    } catch {
      throw new Error(`readiness check failed with HTTP ${res.status}`);
    }
  },
  info: (signal?: AbortSignal) => getJSON<Info>('/admin/info', signal),
  policies: (signal?: AbortSignal) => getJSON<PolicySet>('/admin/policies', signal),
  reload: () => sendJSON<{ version: string; changed: boolean }>('POST', '/admin/policies/reload'),
  dryRun: (req: DryRunRequest) => sendJSON<DryRun>('POST', '/admin/dry-run', req),
  decisions: (f: DecisionFilters, signal?: AbortSignal) =>
    getJSON<DecisionPage>(`/admin/decisions${queryString({ ...f })}`, signal),
  decision: (id: string, signal?: AbortSignal) =>
    getJSON<Decision>(`/admin/decisions/${encodeURIComponent(id)}`, signal),
  stats: (hours: number, tenant: string | undefined, signal?: AbortSignal) =>
    getJSON<Stats>(`/admin/stats${queryString({ hours, tenant })}`, signal),
  budgets: (signal?: AbortSignal) => getJSON<Budgets>('/admin/budgets', signal),
  upstreams: (signal?: AbortSignal) =>
    getJSON<{ items: UpstreamStatus[] }>('/admin/upstreams', signal),
};

const REFRESH_MS = 15_000;

export function useReadiness() {
  return useQuery({
    queryKey: ['readyz'],
    queryFn: ({ signal }) => guardApi.readiness(signal),
    refetchInterval: REFRESH_MS,
  });
}

export function useInfo() {
  return useQuery({ queryKey: ['info'], queryFn: ({ signal }) => guardApi.info(signal) });
}

export function usePolicies() {
  return useQuery({ queryKey: ['policies'], queryFn: ({ signal }) => guardApi.policies(signal) });
}

export function useStats(hours: number, tenant: string | undefined) {
  return useQuery({
    queryKey: ['stats', hours, tenant ?? ''],
    queryFn: ({ signal }) => guardApi.stats(hours, tenant, signal),
    refetchInterval: REFRESH_MS,
    // Refetch keeps the frame: the previous slice stays on screen while the next loads.
    placeholderData: keepPreviousData,
  });
}

export function useDecisions(filters: DecisionFilters) {
  return useQuery({
    queryKey: ['decisions', filters],
    queryFn: ({ signal }) => guardApi.decisions(filters, signal),
    placeholderData: keepPreviousData,
  });
}

export function useDecision(id: string) {
  return useQuery({
    queryKey: ['decision', id],
    queryFn: ({ signal }) => guardApi.decision(id, signal),
  });
}

export function useBudgets() {
  return useQuery({
    queryKey: ['budgets'],
    queryFn: ({ signal }) => guardApi.budgets(signal),
    refetchInterval: REFRESH_MS,
  });
}

export function useUpstreams() {
  return useQuery({
    queryKey: ['upstreams'],
    queryFn: ({ signal }) => guardApi.upstreams(signal),
    refetchInterval: REFRESH_MS,
  });
}

export function useDryRun() {
  return useMutation({ mutationFn: guardApi.dryRun });
}

export function useReload() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: guardApi.reload,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['policies'] });
      void qc.invalidateQueries({ queryKey: ['info'] });
    },
  });
}
