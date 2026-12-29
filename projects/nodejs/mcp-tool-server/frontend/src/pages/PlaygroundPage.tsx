// Tool playground page that calls MCP tools with a client key and shows
// responses and audit entries.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo, useState, type SyntheticEvent } from 'react';
import { Link, useSearchParams } from 'react-router';
import { api, keys } from '../api/admin';
import { mcp, toolError, type CallToolResult, type McpExchange } from '../api/mcp';
import type { AuditEntry, Bucket } from '../api/types';
import { BucketGauge, OutcomeBadge } from '../components/admin';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorState,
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
import { formatNumber } from '../lib/format';
import { exampleArgs } from '../lib/schema';

const MAX_REPEAT = 30;

interface CallRun {
  exchanges: McpExchange<CallToolResult>[];
  /** Why the run stopped early: a call got no answer at all. The answers before it are kept. */
  failure: string | null;
  audit: AuditEntry[] | null;
  /** Why the entries and buckets could not be read, although the calls were made. */
  adminFailure: string | null;
  buckets: Bucket[] | null;
  clientId: string | null;
}

/** Whose key it was, as the server says in a header of every authenticated answer. */
function clientOf(exchanges: McpExchange<CallToolResult>[]): string | null {
  const header = exchanges[0]?.headers.find(([name]) => name.toLowerCase() === 'x-mcp-client');
  return header?.[1] ?? null;
}

function errorText(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function parseArgs(text: string): Record<string, unknown> | string {
  try {
    const value = JSON.parse(text) as unknown;
    if (value === null || typeof value !== 'object' || Array.isArray(value))
      return 'Arguments must be a JSON object';
    return value as Record<string, unknown>;
  } catch (err) {
    return `Arguments are not valid JSON: ${err instanceof Error ? err.message : String(err)}`;
  }
}

function resultLabel(x: McpExchange<CallToolResult>): {
  text: string;
  tone: 'green' | 'amber' | 'red';
} {
  if (x.transportError) return { text: x.transportError, tone: 'red' };
  const err = toolError(x.result);
  if (err) return { text: err.error, tone: err.error === 'rate_limited' ? 'amber' : 'red' };
  return { text: 'ok', tone: 'green' };
}

function ExchangeView({ exchange }: { exchange: McpExchange<CallToolResult> }) {
  const err = toolError(exchange.result);
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <Badge tone={exchange.status === 200 ? 'green' : 'red'}>HTTP {exchange.status}</Badge>
        <span className="text-slate-500">{formatNumber(exchange.durationMs, 1)} ms round trip</span>
      </div>
      {exchange.transportError && (
        <div
          role="alert"
          className="rounded-lg border border-red-200 bg-red-50 px-4 py-3 text-sm text-red-800"
        >
          <p className="font-medium">The request was refused before any tool ran</p>
          <p className="mt-1">{exchange.transportError}</p>
        </div>
      )}
      {err && (
        <div
          role="alert"
          className={`rounded-lg border px-4 py-3 text-sm ${
            err.error === 'rate_limited'
              ? 'border-amber-200 bg-amber-50 text-amber-900'
              : 'border-red-200 bg-red-50 text-red-800'
          }`}
        >
          <p className="font-medium">Tool result with isError: {err.error}</p>
          <p className="mt-1">{err.message}</p>
          {err.retry_after_ms !== undefined && (
            <p className="mt-1">
              Retry after {formatNumber(err.retry_after_ms)} ms
              {err.limit &&
                `; ${err.limit.scope} bucket of ${String(err.limit.capacity)}, refilling ${formatNumber(err.limit.refill_per_sec, 2)} per second`}
              .
            </p>
          )}
        </div>
      )}
      {exchange.result?.structuredContent && (
        <div>
          <p className="mb-1 text-xs font-medium text-slate-500 uppercase">structuredContent</p>
          <JsonBlock label="Tool result" value={exchange.result.structuredContent} />
        </div>
      )}
      <div>
        <p className="mb-1 text-xs font-medium text-slate-500 uppercase">Response headers</p>
        <Table label="Response headers">
          <tbody className="divide-y divide-slate-100">
            {exchange.headers.map(([name, value]) => (
              <tr key={name}>
                <Td className="font-mono text-xs">{name}</Td>
                <Td className="font-mono text-xs break-all">{value}</Td>
              </tr>
            ))}
          </tbody>
        </Table>
        <p className="mt-2 text-xs text-slate-500">
          The server sends no rate-limit headers. A refused call is an MCP tool result with isError,
          and its body carries retry_after_ms and the bucket that refused it; the bucket levels
          after the call are read from the admin API.
        </p>
      </div>
      <details>
        <summary className="cursor-pointer text-sm font-medium text-slate-700">
          JSON-RPC request and response
        </summary>
        <div className="mt-2 grid gap-3 lg:grid-cols-2">
          <JsonBlock label="JSON-RPC request" value={exchange.request} />
          <JsonBlock label="JSON-RPC response" value={exchange.response} />
        </div>
      </details>
    </div>
  );
}

export function PlaygroundPage() {
  const { adminKey, clientKeys } = useCredentials();
  const [params, setParams] = useSearchParams();
  const queryClient = useQueryClient();
  const [chosen, setLabel] = useState('');
  const selected = clientKeys.find((k) => k.label === chosen) ?? clientKeys[0];
  const label = selected?.label ?? '';
  const clientKey = selected?.key ?? null;
  const requestedTool = params.get('tool') ?? '';
  // Edited arguments belong to one tool; switching tools starts again from the schema example.
  const [edited, setEdited] = useState<{ tool: string; text: string } | null>(null);
  const [repeat, setRepeat] = useState(1);

  const listing = useQuery({
    queryKey: ['mcp', 'tools/list', label],
    queryFn: () => mcp.listTools(clientKey ?? ''),
    enabled: clientKey !== null,
  });
  const visible = useMemo(() => listing.data?.result?.tools ?? [], [listing.data]);
  const toolName = requestedTool || visible[0]?.name || '';
  const tool = visible.find((t) => t.name === toolName);
  const hidden = toolName !== '' && listing.data?.result !== undefined && !tool;

  const exampleText = JSON.stringify(tool ? exampleArgs(tool.inputSchema) : {}, null, 2);
  const argsText = edited?.tool === toolName ? edited.text : exampleText;
  const setArgsText = (text: string) => {
    setEdited({ tool: toolName, text });
  };

  const run = useMutation({
    mutationFn: async (): Promise<CallRun> => {
      const args = parseArgs(argsText);
      if (typeof args === 'string') throw new Error(args);
      const exchanges: McpExchange<CallToolResult>[] = [];
      const run: CallRun = {
        exchanges,
        failure: null,
        audit: null,
        adminFailure: null,
        buckets: null,
        clientId: null,
      };
      // Other clients write to the same log, so the run's entries are the ones after this position.
      let start = 0;
      try {
        if (adminKey) start = (await api.audit(adminKey, 1)).chain_length;
      } catch (err) {
        run.adminFailure = errorText(err);
      }
      for (let i = 0; i < repeat; i++) {
        try {
          exchanges.push(await mcp.callTool(clientKey ?? '', toolName, args));
        } catch (err) {
          run.failure = errorText(err);
          break;
        }
      }
      run.clientId = clientOf(exchanges);
      const written = exchanges.filter((x) => !x.transportError).length;
      if (adminKey && written > 0 && !run.adminFailure) {
        try {
          await queryClient.invalidateQueries({ queryKey: keys.admin });
          const { entries } = await api.audit(adminKey, 500);
          run.audit = entries
            .filter((e) => e.seq > start && e.client_id === run.clientId && e.tool === toolName)
            .slice(0, written);
          const levels = await api.rateLimits(adminKey);
          run.buckets = levels.clients.find((c) => c.client_id === run.clientId)?.buckets ?? null;
        } catch (err) {
          run.adminFailure = errorText(err);
        }
      }
      return run;
    },
  });

  const submit = (e: SyntheticEvent) => {
    e.preventDefault();
    run.mutate();
  };

  const argsProblem = (() => {
    const parsed = parseArgs(argsText);
    return typeof parsed === 'string' ? parsed : null;
  })();
  const last = run.data?.exchanges.at(-1);

  return (
    <>
      <PageHeader
        title="Tool playground"
        description="Calls a tool as a registered client: a JSON-RPC tools/call sent to POST /mcp with the client's own API key, so its scopes, rate limits, validation and audit entry are exactly what an AI assistant would get."
      />
      {clientKeys.length === 0 ? (
        <EmptyState title="No client API key is stored in this tab">
          Add one on the{' '}
          <Link className="text-blue-700 hover:underline" to="/keys">
            Keys
          </Link>{' '}
          page. The README lists the local demo keys.
        </EmptyState>
      ) : (
        <div className="grid gap-6 xl:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
          <Card title="Request">
            <form className="space-y-4" onSubmit={submit}>
              <Field
                label="Call as client"
                hint="Keys are stored on the Keys page, in this tab only."
              >
                <select
                  className={inputClass}
                  value={label}
                  onChange={(e) => {
                    setLabel(e.target.value);
                    run.reset();
                  }}
                >
                  {clientKeys.map((k) => (
                    <option key={k.label} value={k.label}>
                      {k.label}
                    </option>
                  ))}
                </select>
              </Field>
              {listing.isLoading && <LoadingState label="Listing the tools this key can see" />}
              {listing.isError && (
                <ErrorState
                  error={listing.error}
                  onRetry={() => {
                    void listing.refetch();
                  }}
                />
              )}
              {listing.data?.transportError && (
                <div
                  role="alert"
                  className="rounded-lg border border-red-200 bg-red-50 px-4 py-3 text-sm text-red-800"
                >
                  <p className="font-medium">tools/list was refused (HTTP {listing.data.status})</p>
                  <p className="mt-1">{listing.data.transportError}</p>
                </div>
              )}
              {listing.data?.result && (
                <Field
                  label="Tool"
                  hint={`tools/list shows this key ${String(visible.length)} tool${visible.length === 1 ? '' : 's'}; tools outside its scopes are hidden.`}
                >
                  <select
                    className={inputClass}
                    value={toolName}
                    onChange={(e) => {
                      setParams({ tool: e.target.value }, { replace: true });
                      run.reset();
                    }}
                  >
                    {visible.map((t) => (
                      <option key={t.name} value={t.name}>
                        {t.name}
                      </option>
                    ))}
                    {hidden && (
                      <option value={toolName}>{toolName} (hidden from this client)</option>
                    )}
                  </select>
                </Field>
              )}
              {hidden && (
                <p className="text-sm text-amber-800">
                  This client cannot see {toolName}. Calling it anyway returns tool_not_available,
                  the same answer as for a tool that does not exist, and is audited as denied.
                </p>
              )}
              {tool?.description && <p className="text-sm text-slate-600">{tool.description}</p>}
              <Field
                label="Arguments (JSON)"
                hint={argsProblem ?? 'Prefilled from the tool input schema with synthetic values.'}
              >
                <textarea
                  className={`${inputClass} font-mono`}
                  rows={8}
                  spellCheck={false}
                  value={argsText}
                  onChange={(e) => {
                    setArgsText(e.target.value);
                  }}
                />
              </Field>
              <Field
                label="Send it this many times"
                hint="Several calls in a row show the token bucket refusing calls."
              >
                <input
                  className={inputClass}
                  type="number"
                  min={1}
                  max={MAX_REPEAT}
                  value={repeat}
                  onChange={(e) => {
                    setRepeat(Math.min(Math.max(Number(e.target.value) || 1, 1), MAX_REPEAT));
                  }}
                />
              </Field>
              <div className="flex gap-2">
                <Button type="submit" disabled={!toolName || argsProblem !== null || run.isPending}>
                  {run.isPending
                    ? 'Calling...'
                    : repeat > 1
                      ? `Call ${String(repeat)} times`
                      : 'Call tool'}
                </Button>
                {tool && (
                  <Button
                    variant="secondary"
                    onClick={() => {
                      setEdited(null);
                    }}
                  >
                    Reset arguments
                  </Button>
                )}
              </div>
            </form>
          </Card>
          <div className="space-y-6">
            {run.isError && <ErrorState error={run.error} />}
            {!run.data && !run.isError && (
              <EmptyState title="No call yet">
                The response, its headers and the audit entry show here.
              </EmptyState>
            )}
            {run.data?.failure && (
              <div
                role="alert"
                className="rounded-lg border border-red-200 bg-red-50 px-4 py-3 text-sm text-red-800"
              >
                <p className="font-medium">
                  Call {run.data.exchanges.length + 1} got no answer: {run.data.failure}
                </p>
                <p className="mt-1">
                  It may have run all the same: check the audit log before sending it again.
                  {repeat > 1 &&
                    ` ${String(run.data.exchanges.length)} of ${String(repeat)} calls were answered; the calls after this one were not sent.`}
                </p>
              </div>
            )}
            {run.data && run.data.exchanges.length > 1 && (
              <Card title={`${String(run.data.exchanges.length)} calls`}>
                <Table label="Calls in this run">
                  <thead>
                    <tr>
                      <Th>#</Th>
                      <Th>HTTP</Th>
                      <Th>Result</Th>
                      <Th className="text-right">Retry after</Th>
                      <Th className="text-right">Time</Th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100">
                    {run.data.exchanges.map((x, i) => {
                      const r = resultLabel(x);
                      const err = toolError(x.result);
                      return (
                        <tr key={i}>
                          <Td className="tabular-nums">{i + 1}</Td>
                          <Td className="tabular-nums">{x.status}</Td>
                          <Td>
                            <Badge tone={r.tone}>{r.text}</Badge>
                          </Td>
                          <Td className="text-right tabular-nums">
                            {err?.retry_after_ms !== undefined
                              ? `${formatNumber(err.retry_after_ms)} ms`
                              : '-'}
                          </Td>
                          <Td className="text-right tabular-nums">
                            {formatNumber(x.durationMs, 1)} ms
                          </Td>
                        </tr>
                      );
                    })}
                  </tbody>
                </Table>
              </Card>
            )}
            {last && (
              <Card
                title={run.data && run.data.exchanges.length > 1 ? 'Last response' : 'Response'}
              >
                <ExchangeView exchange={last} />
              </Card>
            )}
            {run.data && last && (
              <Card title="After the call">
                {!adminKey ? (
                  <p className="text-sm text-slate-600">
                    Store the admin key on the{' '}
                    <Link className="text-blue-700 hover:underline" to="/keys">
                      Keys
                    </Link>{' '}
                    page to see the audit entries and bucket levels here.
                  </p>
                ) : (
                  <div className="space-y-4">
                    {run.data.buckets && (
                      <div className="space-y-3">
                        <p className="text-xs font-medium text-slate-500 uppercase">
                          Buckets of {run.data.clientId}
                        </p>
                        {run.data.buckets.map((b) => (
                          <BucketGauge key={`${b.scope}:${b.tool ?? ''}`} bucket={b} />
                        ))}
                      </div>
                    )}
                    {run.data.adminFailure ? (
                      <p className="text-sm text-red-800">
                        The audit entries could not be read: {run.data.adminFailure}
                      </p>
                    ) : run.data.audit && run.data.audit.length > 0 ? (
                      <div>
                        <p className="mb-1 text-xs font-medium text-slate-500 uppercase">
                          Audit entries of this run
                        </p>
                        <Table label="Audit entries of this run">
                          <thead>
                            <tr>
                              <Th>Seq</Th>
                              <Th>Client</Th>
                              <Th>Tool</Th>
                              <Th>Outcome</Th>
                              <Th>Stored arguments</Th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-slate-100">
                            {run.data.audit.map((e) => (
                              <tr key={e.seq}>
                                <Td className="tabular-nums">{e.seq}</Td>
                                <Td>{e.client_id}</Td>
                                <Td className="font-mono text-xs">{e.tool}</Td>
                                <Td>
                                  <OutcomeBadge outcome={e.outcome} />
                                  {e.reason && (
                                    <span className="ml-2 text-xs text-slate-500">{e.reason}</span>
                                  )}
                                </Td>
                                <Td className="font-mono text-xs break-all">
                                  {JSON.stringify(e.args)}
                                </Td>
                              </tr>
                            ))}
                          </tbody>
                        </Table>
                      </div>
                    ) : run.data.audit ? (
                      <p className="text-sm text-slate-600">
                        No audit entry of this run was found in the newest 500.
                      </p>
                    ) : (
                      <p className="text-sm text-slate-600">
                        No audit entry: the request was refused before the MCP server ran, which is
                        counted on /metrics instead.
                      </p>
                    )}
                  </div>
                )}
              </Card>
            )}
          </div>
        </div>
      )}
    </>
  );
}
