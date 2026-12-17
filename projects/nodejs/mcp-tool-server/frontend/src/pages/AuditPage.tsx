// React page listing audit log entries with filters, hash links and whole-chain
// verification.
//
// Author: Animesh Kumar Dubey

import { useMutation } from '@tanstack/react-query';
import { Fragment, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router';
import { api, keys } from '../api/admin';
import type { AuditEntry, VerifyResponse } from '../api/types';
import { AdminError, AdminKeyMissing, OutcomeBadge } from '../components/admin';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  Field,
  JsonBlock,
  LoadingState,
  PageHeader,
  Table,
  Td,
  Th,
  inputClass,
} from '../components/ui';
import { useCredentials } from '../lib/credentials';
import { formatDateTime, formatNumber, shortHash } from '../lib/format';
import { useAdminQuery } from '../lib/useAdmin';

const PAGE_SIZES = [25, 50, 100, 200, 500];
const OUTCOMES = ['ok', 'denied', 'rate_limited', 'invalid', 'error'];

function VerifyResult({ result }: { result: VerifyResponse }) {
  if (result.ok) {
    return (
      <div
        role="status"
        className="rounded-lg border border-emerald-200 bg-emerald-50 px-4 py-3 text-sm text-emerald-900"
      >
        <p className="font-medium">Chain intact</p>
        <p className="mt-1">
          All {formatNumber(result.entries)} entries recomputed from the genesis hash in{' '}
          {formatNumber(result.duration_ms, 1)} ms. Head{' '}
          <span className="font-mono" title={result.head_hash}>
            {shortHash(result.head_hash, 16)}
          </span>
          .
        </p>
      </div>
    );
  }
  return (
    <div
      role="alert"
      className="rounded-lg border border-red-200 bg-red-50 px-4 py-3 text-sm text-red-900"
    >
      <p className="font-medium">Chain broken</p>
      <p className="mt-1">
        {result.error
          ? `At position ${String(result.error.position)}: ${result.error.reason}. `
          : ''}
        {formatNumber(result.entries)} entries verified before it.
      </p>
    </div>
  );
}

/** Newest first, so each entry's prev_hash should equal the hash of the row below it. */
function linkedToNext(entries: AuditEntry[], index: number): boolean | null {
  const next = entries[index + 1];
  if (!next || next.seq !== (entries[index]?.seq ?? 0) - 1) return null;
  return entries[index]?.prev_hash === next.hash;
}

export function AuditPage() {
  const [params, setParams] = useSearchParams();
  const limit = Number(params.get('limit') ?? 50);
  const pageSize = PAGE_SIZES.includes(limit) ? limit : 50;
  const client = params.get('client') ?? '';
  const tool = params.get('tool') ?? '';
  const outcome = params.get('outcome') ?? '';
  const [open, setOpen] = useState<number | null>(null);
  const { adminKey } = useCredentials();

  const audit = useAdminQuery(keys.audit(pageSize), (k) => api.audit(k, pageSize), {
    refetchInterval: 5_000,
  });
  const verify = useMutation({ mutationFn: () => api.verifyAudit(adminKey ?? '') });

  const setParam = (key: string, value: string) => {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    setParams(next, { replace: true });
  };

  const entries = useMemo(() => audit.data?.entries ?? [], [audit.data]);
  const clientIds = useMemo(() => [...new Set(entries.map((e) => e.client_id))].sort(), [entries]);
  const toolNames = useMemo(() => [...new Set(entries.map((e) => e.tool))].sort(), [entries]);
  const shown = entries
    .map((entry, index) => ({ entry, linked: linkedToNext(entries, index) }))
    .filter(
      ({ entry }) =>
        (!client || entry.client_id === client) &&
        (!tool || entry.tool === tool) &&
        (!outcome || entry.outcome === outcome),
    );

  return (
    <>
      <PageHeader
        title="Audit log"
        description="One hash-chained entry per tool call, newest first. Each entry stores the previous entry's hash, so an edit, deletion or reordering breaks the chain. Sensitive arguments are already redacted when written."
        actions={
          <Button
            disabled={!adminKey || verify.isPending}
            onClick={() => {
              verify.mutate();
            }}
          >
            {verify.isPending ? 'Verifying...' : 'Verify the whole chain'}
          </Button>
        }
      />
      {!audit.hasKey && <AdminKeyMissing />}
      {verify.data && (
        <div className="mb-6">
          <VerifyResult result={verify.data} />
        </div>
      )}
      {verify.isError && (
        <div className="mb-6">
          <AdminError error={verify.error} />
        </div>
      )}
      {audit.isLoading && <LoadingState label="Loading the audit log" />}
      {audit.isError && (
        <AdminError
          error={audit.error}
          onRetry={() => {
            void audit.refetch();
          }}
        />
      )}
      {audit.data && (
        <Card
          title={
            <span>
              {formatNumber(audit.data.chain_length)} entries in the {audit.data.backend} store,
              head{' '}
              <span className="font-mono font-normal" title={audit.data.head_hash}>
                {shortHash(audit.data.head_hash, 16)}
              </span>
            </span>
          }
        >
          <div className="mb-4 grid gap-3 sm:grid-cols-4">
            <Field label="Newest">
              <select
                className={inputClass}
                value={pageSize}
                onChange={(e) => {
                  setParam('limit', e.target.value);
                }}
              >
                {PAGE_SIZES.map((n) => (
                  <option key={n} value={n}>
                    {n} entries
                  </option>
                ))}
              </select>
            </Field>
            <Field label="Client">
              <select
                className={inputClass}
                value={client}
                onChange={(e) => {
                  setParam('client', e.target.value);
                }}
              >
                <option value="">All clients</option>
                {clientIds.map((c) => (
                  <option key={c}>{c}</option>
                ))}
              </select>
            </Field>
            <Field label="Tool">
              <select
                className={inputClass}
                value={tool}
                onChange={(e) => {
                  setParam('tool', e.target.value);
                }}
              >
                <option value="">All tools</option>
                {toolNames.map((t) => (
                  <option key={t}>{t}</option>
                ))}
              </select>
            </Field>
            <Field label="Outcome">
              <select
                className={inputClass}
                value={outcome}
                onChange={(e) => {
                  setParam('outcome', e.target.value);
                }}
              >
                <option value="">All outcomes</option>
                {OUTCOMES.map((o) => (
                  <option key={o}>{o}</option>
                ))}
              </select>
            </Field>
          </div>
          {shown.length === 0 ? (
            <EmptyState
              title={entries.length ? 'No entries match the filters' : 'The audit log is empty'}
            />
          ) : (
            <Table label="Audit entries">
              <thead>
                <tr>
                  <Th>Seq</Th>
                  <Th>Time</Th>
                  <Th>Client</Th>
                  <Th>Tool</Th>
                  <Th>Outcome</Th>
                  <Th className="text-right">Latency</Th>
                  <Th>Hash</Th>
                  <Th />
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {shown.map(({ entry, linked }) => (
                  <Fragment key={entry.seq}>
                    <tr>
                      <Td className="tabular-nums">{entry.seq}</Td>
                      <Td className="whitespace-nowrap">{formatDateTime(entry.ts)}</Td>
                      <Td>
                        {entry.client_id}
                        <span className="ml-1 text-xs text-slate-400">{entry.transport}</span>
                      </Td>
                      <Td className="font-mono text-xs">{entry.tool}</Td>
                      <Td>
                        <OutcomeBadge outcome={entry.outcome} />
                        {entry.reason && (
                          <span className="ml-2 text-xs text-slate-500">{entry.reason}</span>
                        )}
                      </Td>
                      <Td className="text-right tabular-nums">
                        {formatNumber(entry.latency_ms, 1)} ms
                      </Td>
                      <Td className="font-mono text-xs">
                        <span title={entry.hash}>{shortHash(entry.hash, 10)}</span>
                        {linked === false && (
                          <Badge tone="red" title="prev_hash does not match the entry before it">
                            link broken
                          </Badge>
                        )}
                      </Td>
                      <Td className="text-right">
                        <Button
                          variant="secondary"
                          aria-expanded={open === entry.seq}
                          aria-label={`Details of entry ${String(entry.seq)}`}
                          onClick={() => {
                            setOpen(open === entry.seq ? null : entry.seq);
                          }}
                        >
                          {open === entry.seq ? 'Hide' : 'Details'}
                        </Button>
                      </Td>
                    </tr>
                    {open === entry.seq && (
                      <tr>
                        <td colSpan={8} className="bg-slate-50 px-3 py-3">
                          <div className="grid gap-3 lg:grid-cols-2">
                            <div>
                              <p className="mb-1 text-xs font-medium text-slate-500 uppercase">
                                Arguments as stored
                              </p>
                              <JsonBlock
                                label={`Arguments of entry ${String(entry.seq)}`}
                                value={entry.args}
                              />
                            </div>
                            <dl className="space-y-2 text-xs">
                              <div>
                                <dt className="font-medium text-slate-500">prev_hash</dt>
                                <dd className="font-mono break-all">{entry.prev_hash}</dd>
                              </div>
                              <div>
                                <dt className="font-medium text-slate-500">hash</dt>
                                <dd className="font-mono break-all">{entry.hash}</dd>
                              </div>
                              {entry.client_seq !== undefined && (
                                <div>
                                  <dt className="font-medium text-slate-500">client_seq</dt>
                                  <dd className="font-mono">{entry.client_seq}</dd>
                                </div>
                              )}
                            </dl>
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                ))}
              </tbody>
            </Table>
          )}
        </Card>
      )}
    </>
  );
}
