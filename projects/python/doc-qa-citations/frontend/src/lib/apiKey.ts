// Keeps the upload API key in session storage and exposes it to React through a
// subscribable hook.
//
// Author: Animesh Kumar Dubey

import { useSyncExternalStore } from 'react';

// The upload key (X-API-Key) is kept in sessionStorage only: it is gone when the tab closes
// and is never written into the build or sent anywhere but the upload request.
const STORAGE_KEY = 'doc-qa.api-key';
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
