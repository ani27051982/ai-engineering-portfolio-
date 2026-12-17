// Alerts list: every alert with its rule, severity, state, value against the
// threshold and its pending, firing and resolved times.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';

import { listAlerts } from '../api/client';
import type { AlertState } from '../api/types';
import {
  Badge,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
  type Tone,
} from '../components/ui';
import { formatTime } from '../lib/format';

const stateTone: Record<AlertState, Tone> = { pending: 'amber', firing: 'red', resolved: 'green' };

function formatValue(value: number | null): string {
  return value === null ? '-' : String(value);
}

export function AlertsPage() {
  const [state, setState] = useState<AlertState | ''>('');
  const alerts = useQuery({ queryKey: ['alerts', state], queryFn: () => listAlerts(state) });
  const firing = alerts.data?.filter((a) => a.state === 'firing').length ?? 0;

  return (
    <>
      <PageHeader
        title="Alerts"
        description="Rules from config/alert_rules.yaml, evaluated on a schedule. An alert goes pending when its condition holds, firing once it held for the rule's duration, and resolved when it clears."
        actions={
          <div className="w-44">
            <Field label="State" htmlFor="alert-state">
              <select
                id="alert-state"
                className={inputClass}
                value={state}
                onChange={(e) => setState(e.target.value as AlertState | '')}
              >
                <option value="">all</option>
                <option value="pending">pending</option>
                <option value="firing">firing</option>
                <option value="resolved">resolved</option>
              </select>
            </Field>
          </div>
        }
      />
      {alerts.isPending && <Spinner />}
      {alerts.isError && (
        <ErrorState message={alerts.error.message} onRetry={() => void alerts.refetch()} />
      )}
      {alerts.data && alerts.data.length === 0 && <EmptyState title="No alerts" />}
      {alerts.data && alerts.data.length > 0 && (
        <Card
          title={`${String(alerts.data.length)} alerts`}
          actions={firing > 0 ? <Badge tone="red">{firing} firing</Badge> : undefined}
        >
          <div className="overflow-x-auto">
            <table className="min-w-full text-left text-sm">
              <thead className="text-xs uppercase tracking-wide text-slate-500">
                <tr>
                  <th className="py-2 pr-4">Rule</th>
                  <th className="py-2 pr-4">State</th>
                  <th className="py-2 pr-4">Severity</th>
                  <th className="py-2 pr-4 text-right">Value / threshold</th>
                  <th className="py-2 pr-4">Started</th>
                  <th className="py-2 pr-4">Fired</th>
                  <th className="py-2">Resolved</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {alerts.data.map((a) => (
                  <tr key={a.alert_id}>
                    <td className="py-2 pr-4">
                      <p className="font-medium text-slate-900">{a.rule}</p>
                      <p className="text-xs text-slate-500">{a.summary}</p>
                      <div className="mt-1 flex flex-wrap gap-1">
                        {Object.entries(a.labels).map(([k, v]) => (
                          <Badge key={k}>
                            {k}={v}
                          </Badge>
                        ))}
                      </div>
                    </td>
                    <td className="py-2 pr-4">
                      <Badge tone={stateTone[a.state]}>{a.state}</Badge>
                    </td>
                    <td className="py-2 pr-4">{a.severity}</td>
                    <td className="py-2 pr-4 text-right whitespace-nowrap">
                      {formatValue(a.value)} / {a.threshold}
                    </td>
                    <td className="py-2 pr-4 whitespace-nowrap">{formatTime(a.started_at)}</td>
                    <td className="py-2 pr-4 whitespace-nowrap">{formatTime(a.fired_at)}</td>
                    <td className="py-2 whitespace-nowrap">{formatTime(a.resolved_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      )}
    </>
  );
}
