// Keeps the console key in sessionStorage and exposes it to React through a
// subscribable hook.
//
// Author: Animesh Kumar Dubey

import { useSyncExternalStore } from 'react';

/**
 * The console key (sent as X-Console-Key) lives in sessionStorage only: it is never written into
 * the bundle, and it is gone when the tab closes.
 */
const STORAGE_KEY = 'support.consoleKey';
const listeners = new Set<() => void>();

export function getConsoleKey(): string {
  try {
    return sessionStorage.getItem(STORAGE_KEY) ?? '';
  } catch {
    return '';
  }
}

export function setConsoleKey(key: string): void {
  const trimmed = key.trim();
  if (trimmed) sessionStorage.setItem(STORAGE_KEY, trimmed);
  else sessionStorage.removeItem(STORAGE_KEY);
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export function useConsoleKey(): string {
  return useSyncExternalStore(subscribe, getConsoleKey, () => '');
}
