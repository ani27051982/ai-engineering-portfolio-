// React page for storing the admin key and client API keys in this tab's
// sessionStorage.
//
// Author: Animesh Kumar Dubey

import { useQueryClient } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';
import { keys } from '../api/admin';
import { Button, Card, Field, PageHeader, Table, Td, Th, inputClass } from '../components/ui';
import {
  clearCredentials,
  maskKey,
  removeClientKey,
  saveClientKey,
  setAdminKey,
  useCredentials,
} from '../lib/credentials';

export function KeysPage() {
  const { adminKey, clientKeys } = useCredentials();
  const queryClient = useQueryClient();
  const [adminDraft, setAdminDraft] = useState('');
  const [label, setLabel] = useState('');
  const [clientDraft, setClientDraft] = useState('');

  const dropAdminQueries = () => {
    queryClient.removeQueries({ queryKey: keys.admin });
  };

  const saveAdmin = (e: SyntheticEvent) => {
    e.preventDefault();
    setAdminKey(adminDraft);
    setAdminDraft('');
    dropAdminQueries();
  };

  const addClient = (e: SyntheticEvent) => {
    e.preventDefault();
    saveClientKey(label, clientDraft);
    setLabel('');
    setClientDraft('');
  };

  return (
    <>
      <PageHeader
        title="Keys"
        description="Keys are kept in this tab's sessionStorage only: they survive a reload and are gone when the tab closes. They are sent only to this UI's own /api path as a bearer token."
        actions={
          <Button
            variant="secondary"
            onClick={() => {
              clearCredentials();
              dropAdminQueries();
            }}
          >
            Forget all keys
          </Button>
        }
      />
      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="Admin key">
          <p className="text-sm text-slate-600">
            Reads the /admin API: clients, the tool catalog, the audit log and rate-limit levels. It
            cannot call tools. The server stores only its SHA-256 digest (ADMIN_KEY_SHA256).
          </p>
          <p className="mt-3 text-sm">
            Stored: <span className="font-mono">{adminKey ? maskKey(adminKey) : 'none'}</span>
          </p>
          <form className="mt-4 space-y-3" onSubmit={saveAdmin}>
            <Field label="Admin key">
              <input
                className={inputClass}
                type="password"
                autoComplete="off"
                value={adminDraft}
                onChange={(e) => {
                  setAdminDraft(e.target.value);
                }}
              />
            </Field>
            <div className="flex gap-2">
              <Button type="submit" disabled={!adminDraft.trim()}>
                Save admin key
              </Button>
              {adminKey && (
                <Button
                  variant="secondary"
                  onClick={() => {
                    setAdminKey(null);
                    dropAdminQueries();
                  }}
                >
                  Remove
                </Button>
              )}
            </div>
          </form>
        </Card>
        <Card title="Client API keys">
          <p className="text-sm text-slate-600">
            The playground calls tools as one of these clients, through POST /mcp, so the
            client&apos;s scopes, rate limits and audit trail apply exactly as for an AI assistant.
          </p>
          <form
            className="mt-4 grid gap-3 sm:grid-cols-[1fr_2fr_auto] sm:items-end"
            onSubmit={addClient}
          >
            <Field label="Label">
              <input
                className={inputClass}
                placeholder="ops-assistant"
                value={label}
                onChange={(e) => {
                  setLabel(e.target.value);
                }}
              />
            </Field>
            <Field label="Client API key">
              <input
                className={inputClass}
                type="password"
                autoComplete="off"
                value={clientDraft}
                onChange={(e) => {
                  setClientDraft(e.target.value);
                }}
              />
            </Field>
            <Button type="submit" disabled={!label.trim() || !clientDraft.trim()}>
              Add key
            </Button>
          </form>
          {clientKeys.length > 0 && (
            <div className="mt-4">
              <Table label="Stored client keys">
                <thead>
                  <tr>
                    <Th>Label</Th>
                    <Th>Key</Th>
                    <Th />
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {clientKeys.map((k) => (
                    <tr key={k.label}>
                      <Td className="font-medium">{k.label}</Td>
                      <Td className="font-mono text-xs">{maskKey(k.key)}</Td>
                      <Td className="text-right">
                        <Button
                          variant="secondary"
                          aria-label={`Remove ${k.label}`}
                          onClick={() => {
                            removeClientKey(k.label);
                          }}
                        >
                          Remove
                        </Button>
                      </Td>
                    </tr>
                  ))}
                </tbody>
              </Table>
            </div>
          )}
        </Card>
      </div>
      <p className="mt-6 text-sm text-slate-500">
        For a local run, the README lists the demo client keys and the demo admin key that match the
        digests in config/clients.json and the compose file. They are for local use only.
      </p>
    </>
  );
}
