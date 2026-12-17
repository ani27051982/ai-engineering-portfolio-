// React page that fills a simulated alert from a scenario, posts it to the API
// and opens the incident.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';
import { Link, useNavigate } from 'react-router';

import { listScenarios, postAlert } from '../api/agents';
import { describeError } from '../api/client';
import type { AlertIn, Scenario } from '../api/types';
import {
  Badge,
  Button,
  Card,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
} from '../components/ui';
import { humanize } from '../lib/format';

const SERVICE = /^[a-z0-9-]{1,64}$/;
const SIGNAL = /^[a-z0-9_]{1,64}$/;

export function TriggerPage() {
  const navigate = useNavigate();
  const qc = useQueryClient();
  const scenarios = useQuery({
    queryKey: ['scenarios'],
    queryFn: ({ signal }) => listScenarios(signal),
    staleTime: 60_000,
  });
  const [scenarioId, setScenarioId] = useState('');
  const [service, setService] = useState('');
  const [signalName, setSignalName] = useState('');
  const [summary, setSummary] = useState('');
  const [value, setValue] = useState('');
  const fire = useMutation({
    mutationFn: postAlert,
    onSuccess: async (res) => {
      await qc.invalidateQueries({ queryKey: ['incidents'] });
      if (res.outcome === 'opened' && res.incident_id)
        void navigate(`/incident/${encodeURIComponent(res.incident_id)}`);
    },
  });
  const selected: Scenario | undefined = scenarios.data?.find((s) => s.id === scenarioId);

  function pick(id: string) {
    setScenarioId(id);
    const s = scenarios.data?.find((x) => x.id === id);
    if (!s) return;
    setService(s.alert.service);
    setSignalName(s.alert.signal);
    setSummary(s.alert.summary);
    setValue(s.alert.value === null ? '' : String(s.alert.value));
    fire.reset();
  }

  const valid =
    !!scenarioId && SERVICE.test(service) && SIGNAL.test(signalName) && summary.trim().length > 0;

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    const alert: AlertIn = {
      scenario: scenarioId,
      service,
      signal: signalName,
      summary: summary.trim(),
    };
    if (value.trim()) alert.value = Number(value);
    fire.mutate(alert);
  }

  const res = fire.data;
  return (
    <>
      <PageHeader
        title="Trigger a simulated alert"
        description="Each scenario is a deterministic fault in the simulated estate. The alert goes to POST /alerts like any monitoring system's would; the scenario only tells the simulator which fault the agents' tools will observe."
      />
      <div className="grid gap-6 lg:grid-cols-[1fr_22rem]">
        <Card title="Alert">
          {scenarios.isPending ? (
            <Spinner />
          ) : scenarios.isError ? (
            <ErrorState
              message={describeError(scenarios.error)}
              onRetry={() => void scenarios.refetch()}
            />
          ) : (
            <form onSubmit={onSubmit} className="space-y-4" aria-label="Alert">
              <Field
                label="Scenario"
                htmlFor="scenario"
                hint={`${scenarios.data.length} scenarios`}
              >
                <select
                  id="scenario"
                  className={inputClass}
                  value={scenarioId}
                  onChange={(e) => pick(e.target.value)}
                >
                  <option value="" disabled>
                    choose a scenario
                  </option>
                  {scenarios.data.map((s) => (
                    <option key={s.id} value={s.id}>
                      {s.id}: {s.title}
                    </option>
                  ))}
                </select>
              </Field>
              <div className="grid gap-3 sm:grid-cols-3">
                <Field label="Service" htmlFor="service">
                  <input
                    id="service"
                    className={inputClass}
                    value={service}
                    onChange={(e) => setService(e.target.value)}
                  />
                </Field>
                <Field label="Signal" htmlFor="signal">
                  <input
                    id="signal"
                    className={inputClass}
                    value={signalName}
                    onChange={(e) => setSignalName(e.target.value)}
                  />
                </Field>
                <Field label="Value" htmlFor="value">
                  <input
                    id="value"
                    type="number"
                    step="any"
                    className={inputClass}
                    value={value}
                    onChange={(e) => setValue(e.target.value)}
                  />
                </Field>
              </div>
              <Field label="Summary" htmlFor="summary">
                <input
                  id="summary"
                  className={inputClass}
                  value={summary}
                  onChange={(e) => setSummary(e.target.value)}
                  maxLength={500}
                />
              </Field>
              {fire.isError && <ErrorState message={describeError(fire.error)} />}
              {res && res.outcome !== 'opened' && (
                <div
                  role="status"
                  className="rounded-md border border-slate-200 bg-slate-50 px-4 py-3 text-sm text-slate-700"
                >
                  {res.outcome === 'queued' ? (
                    <>
                      Queued on <span className="font-mono">{res.topic}</span> as {res.alert_id};
                      the worker opens the incident.{' '}
                      <Link to="/" className="text-brand-700 hover:underline">
                        Watch the incident list
                      </Link>
                    </>
                  ) : (
                    <>
                      {humanize(res.outcome)}: the alert joined{' '}
                      {res.incident_id ? (
                        <Link
                          to={`/incident/${encodeURIComponent(res.incident_id)}`}
                          className="text-brand-700 hover:underline"
                        >
                          {res.incident_id}
                        </Link>
                      ) : (
                        'an open incident'
                      )}
                      .
                    </>
                  )}
                </div>
              )}
              <Button type="submit" disabled={!valid || fire.isPending}>
                {fire.isPending ? 'Sending' : 'Fire alert'}
              </Button>
            </form>
          )}
        </Card>
        <Card title="Scenario">
          {selected ? (
            <div className="space-y-2 text-sm">
              <p className="font-medium text-slate-900">{selected.title}</p>
              {selected.description && <p className="text-slate-700">{selected.description}</p>}
              <div className="flex flex-wrap gap-1">
                {selected.tags.map((t) => (
                  <Badge key={t}>{humanize(t)}</Badge>
                ))}
              </div>
            </div>
          ) : (
            <p className="text-sm text-slate-500">Pick a scenario to fill in its alert.</p>
          )}
        </Card>
      </div>
    </>
  );
}
