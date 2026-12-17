// Keeps the approver API key in session storage and exposes it to React through
// a subscribable hook.
//
// Author: Animesh Kumar Dubey

import { useSyncExternalStore } from 'react';

// The approver API key (APPROVER_API_KEYS on the server) is kept in sessionStorage only (cleared when the tab
// closes) and never written into the build.
const STORAGE_KEY = 'incident-command.api-key';
const listeners = new Set<() => void>();

export function getApiKey(): string {
  try {
    return sessionStorage.getItem(STORAGE_KEY) ?? '';
  } catch {
    return '';
  }
}

export function setApiKey(value: string): void {
  const trimmed = value.trim();
  if (trimmed) sessionStorage.setItem(STORAGE_KEY, trimmed);
  else sessionStorage.removeItem(STORAGE_KEY);
  listeners.forEach((l) => {
    l();
  });
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export function useApiKey(): string {
  return useSyncExternalStore(subscribe, getApiKey, () => '');
}
