// React settings page where the user saves or clears the approver API key for
// the current tab.
//
// Author: Animesh Kumar Dubey

import { useQueryClient } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';

import { Button, Card, Field, inputClass, PageHeader } from '../components/ui';
import { setApiKey, useApiKey } from '../lib/apiKey';

export function SettingsPage() {
  const current = useApiKey();
  const [value, setValue] = useState(current);
  const [saved, setSaved] = useState(false);
  const queryClient = useQueryClient();

  function store(key: string) {
    setApiKey(key);
    // Refetch everything with the new key.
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
        description="Reading incidents needs no key; approving or rejecting an action does. The key is one of APPROVER_API_KEYS on the server, and the API logs a short digest of it next to the approver's name."
      />
      <Card title="Approver key" className="max-w-xl">
        <form onSubmit={onSubmit} className="space-y-4">
          <Field
            label="X-API-Key"
            htmlFor="api-key"
            hint="Kept in this browser tab's session storage only and sent as the X-API-Key header with approvals."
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
              placeholder="paste a key"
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
    </>
  );
}
