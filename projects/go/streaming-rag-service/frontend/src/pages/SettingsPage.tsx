// Settings page where the user sets or clears the API key kept for this browser
// tab.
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
    // Everything shown so far belongs to the previous tenant.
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
        description="The API key selects the tenant: every document, search and answer is scoped to it."
      />
      <Card title="API key" className="max-w-xl">
        <form onSubmit={onSubmit} className="space-y-4">
          <Field
            label="X-API-Key"
            htmlFor="api-key"
            hint="Kept in this browser tab's session storage only and sent as the X-API-Key header. Keys are configured on the server with RAG_API_KEYS."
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
