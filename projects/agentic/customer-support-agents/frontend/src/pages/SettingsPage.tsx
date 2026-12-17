// Settings page where an operator saves, checks and clears the console key for
// this tab.
//
// Author: Animesh Kumar Dubey

import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useState } from 'react';

import { api } from '../api/client';
import { Badge, Button, Card, PageHeader } from '../components/ui';
import { setConsoleKey, useConsoleKey } from '../lib/consoleKey';

export function SettingsPage() {
  const key = useConsoleKey();
  const queryClient = useQueryClient();
  const [value, setValue] = useState(key);
  const meta = useQuery({ queryKey: ['meta'], queryFn: api.meta, staleTime: 60_000 });
  const check = useQuery({
    queryKey: ['stats', 'check', key],
    queryFn: api.stats,
    enabled: key !== '',
    retry: false,
  });

  function save() {
    setConsoleKey(value);
    void queryClient.invalidateQueries();
  }

  function clear() {
    setValue('');
    setConsoleKey('');
    queryClient.clear();
  }

  return (
    <>
      <PageHeader title="Settings" />
      <Card title="Console key">
        <form
          onSubmit={(e) => {
            e.preventDefault();
            save();
          }}
          className="space-y-3"
        >
          <p className="text-sm text-slate-600">
            The agent console sends this key as <code>X-Console-Key</code>. It is one of the API's{' '}
            <code>CONSOLE_API_KEYS</code>, kept in this tab's session storage only and never built
            into the page.
          </p>
          {meta.data && !meta.data.console_auth && (
            <p role="note" className="rounded-lg bg-amber-50 px-3 py-2 text-sm text-amber-900">
              The API reports that no console keys are configured, so the console endpoints are
              switched off. Set CONSOLE_API_KEYS on the API.
            </p>
          )}
          <label className="block text-sm font-medium text-slate-700">
            Key
            <input
              type="password"
              autoComplete="off"
              value={value}
              onChange={(e) => setValue(e.target.value)}
              className="mt-1 block w-full max-w-md rounded-lg border border-slate-300 px-3 py-2 text-sm"
            />
          </label>
          <div className="flex items-center gap-2">
            <Button type="submit">Save</Button>
            <Button variant="secondary" onClick={clear} disabled={!key && !value}>
              Clear
            </Button>
            {key !== '' &&
              (check.isPending ? (
                <span className="text-sm text-slate-500">Checking...</span>
              ) : check.isError ? (
                <Badge tone="negative">{check.error.message}</Badge>
              ) : (
                <Badge tone="positive">key accepted</Badge>
              ))}
          </div>
        </form>
      </Card>
    </>
  );
}
