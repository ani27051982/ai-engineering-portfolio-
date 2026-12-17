// Keeps the admin key in session storage and exposes it to React through a
// subscribable hook.
//
// Author: Animesh Kumar Dubey

import { useSyncExternalStore } from 'react';

// The admin key is kept in sessionStorage only (cleared when the tab closes) and is
// never written into the build. It is sent as `Authorization: Bearer <key>`.
const STORAGE_KEY = 'guard-console.admin-key';
const listeners = new Set<() => void>();

export function getAdminKey(): string {
  try {
    return sessionStorage.getItem(STORAGE_KEY) ?? '';
  } catch {
    return '';
  }
}

export function setAdminKey(value: string): void {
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

export function useAdminKey(): string {
  return useSyncExternalStore(subscribe, getAdminKey, () => '');
}
