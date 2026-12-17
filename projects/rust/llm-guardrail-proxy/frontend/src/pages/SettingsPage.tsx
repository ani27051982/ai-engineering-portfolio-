// Settings page for entering or clearing the admin key and viewing the proxy
// info.
//
// Author: Animesh Kumar Dubey

import { useQueryClient } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';

import { describeError } from '../api/client';
import { useInfo } from '../api/guard';
import { Button, Card, ErrorState, Field, inputClass, PageHeader } from '../components/ui';
import { setAdminKey, useAdminKey } from '../lib/adminKey';

export function SettingsPage() {
  const current = useAdminKey();
  const [value, setValue] = useState(current);
  const [saved, setSaved] = useState(false);
  const queryClient = useQueryClient();
  const info = useInfo();

  function store(key: string) {
    setAdminKey(key);
    void queryClient.resetQueries();
    setSaved(true);
  }

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    store(value);
  }

  return (
    <>
      <PageHeader
        title="Settings"
        description="The console reads the proxy's admin API (/admin/*), which needs the admin key unless the server runs with GUARD_ALLOW_ANONYMOUS_ADMIN=true."
      />
      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="Admin key">
          <form onSubmit={onSubmit} className="space-y-4">
            <Field
              label="Admin key"
              htmlFor="admin-key"
              hint="Kept in this browser tab's session storage only and sent as Authorization: Bearer. It is set on the server with GUARD_ADMIN_KEY; tenant API keys do not work here."
            >
              <input
                id="admin-key"
                type="password"
                autoComplete="off"
                className={inputClass}
                value={value}
                onChange={(e) => {
                  setValue(e.target.value);
                  setSaved(false);
                }}
                placeholder="paste the admin key"
              />
            </Field>
            <div className="flex items-center gap-3">
              <Button type="submit">Save</Button>
              <Button
                variant="secondary"
                onClick={() => {
                  setValue('');
                  store('');
                }}
              >
                Clear
              </Button>
              {saved && (
                <span role="status" className="text-sm text-emerald-700">
                  {value.trim() ? 'Saved for this tab.' : 'Cleared.'}
                </span>
              )}
            </div>
          </form>
        </Card>
        <Card title="Proxy">
          {info.isError && <ErrorState message={describeError(info.error)} />}
          {info.data && (
            <dl className="grid grid-cols-2 gap-3 text-sm">
              {(
                [
                  ['Service', `${info.data.service} ${info.data.version}`],
                  ['Instance', info.data.instance],
                  ['Policy version', info.data.policy_version],
                  ['Policy source', info.data.policy_source],
                  ['Injection model', info.data.injection_model],
                  ['Decisions sink', info.data.decisions_sink],
                  ['Decisions store', info.data.decisions_store],
                  ['Limits', info.data.limits],
                  ['Stream hold-back', `${info.data.stream_holdback_bytes} bytes`],
                ] as const
              ).map(([k, v]) => (
                <div key={k}>
                  <dt className="text-xs text-slate-500">{k}</dt>
                  <dd className="break-all font-mono text-xs text-slate-900">{v}</dd>
                </div>
              ))}
            </dl>
          )}
        </Card>
      </div>
    </>
  );
}
