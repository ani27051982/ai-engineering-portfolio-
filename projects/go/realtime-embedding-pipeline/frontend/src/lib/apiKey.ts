// Keeps the API key in session storage and exposes it to React through a
// subscribable hook.
//
// Author: Animesh Kumar Dubey

import { useSyncExternalStore } from 'react';

// The API key selects the tenant. It is kept in sessionStorage only (cleared when the tab
// closes) and never written into the build.
const STORAGE_KEY = 'embedpipe-console.api-key';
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

/** Calls listener after every change of the key; returns how to stop. */
export function subscribeApiKey(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export function useApiKey(): string {
  return useSyncExternalStore(subscribeApiKey, getApiKey, () => '');
}
