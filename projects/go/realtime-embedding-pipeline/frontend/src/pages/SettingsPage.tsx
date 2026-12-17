// React settings page for setting the tab's API key and checking whether the
// backend is ready.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';

import { describeError } from '../api/client';
import { api } from '../api/embedpipe';
import { Button, Card, ErrorState, Field, inputClass, PageHeader, Spinner } from '../components/ui';
import { setApiKey, useApiKey } from '../lib/apiKey';

export function SettingsPage() {
  const current = useApiKey();
  const [value, setValue] = useState(current);
  const [saved, setSaved] = useState(false);
  const ready = useQuery({
    queryKey: ['readyz'],
    queryFn: ({ signal }) => api.readiness(signal),
    retry: false,
  });

  function save(e: SyntheticEvent) {
    e.preventDefault();
    setApiKey(value);
    setSaved(true);
  }

  return (
    <>
      <PageHeader
        title="Settings"
        description="The API key selects your tenant. It is kept in this browser tab's session storage only and sent as the X-API-Key header."
      />
      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="API key">
          <form onSubmit={save} className="space-y-4" aria-label="API key">
            <Field
              label="Key"
              htmlFor="api-key"
              hint="The local stack accepts dev-key-0001 (tenant demo) and dev-key-0002 (tenant other)."
            >
              <input
                id="api-key"
                type="password"
                autoComplete="off"
                className={inputClass}
                value={value}
                onChange={(e) => {
                  setValue(e.target.value);
                  setSaved(false);
                }}
              />
            </Field>
            <div className="flex items-center gap-3">
              <Button type="submit">Save</Button>
              <Button
                variant="secondary"
                onClick={() => {
                  setValue('');
                  setApiKey('');
                  setSaved(false);
                }}
              >
                Clear
              </Button>
              {saved && (
                <span role="status" className="text-sm text-emerald-700">
                  Saved for this tab.
                </span>
              )}
            </div>
          </form>
        </Card>
        <Card title="Backend">
          {ready.isPending && <Spinner label="Checking the API" />}
          {ready.isError && <ErrorState message={describeError(ready.error)} />}
          {ready.data && (
            <div className="text-sm">
              <p className={ready.data.ready ? 'text-emerald-700' : 'text-red-700'}>
                {ready.data.ready ? 'Ready' : 'Not ready'}
              </p>
              <dl className="mt-2 grid grid-cols-2 gap-y-1">
                {Object.entries(ready.data.checks).map(([k, v]) => (
                  <div key={k} className="contents">
                    <dt className="text-slate-500">{k}</dt>
                    <dd className="text-right font-mono">{v}</dd>
                  </div>
                ))}
              </dl>
            </div>
          )}
        </Card>
      </div>
    </>
  );
}
