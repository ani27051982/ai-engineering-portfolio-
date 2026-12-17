// Author: Animesh Kumar Dubey

/**
 * Keys typed into the UI live in sessionStorage only: they survive a reload of this tab, are gone
 * when the tab closes, and are never part of the build, a URL or a query key.
 */
import { useSyncExternalStore } from 'react';

export const ADMIN_KEY_STORAGE = 'mcp-admin.admin-key';
export const CLIENT_KEYS_STORAGE = 'mcp-admin.client-keys';

export interface ClientKey {
  label: string;
  key: string;
}

export interface Credentials {
  adminKey: string | null;
  clientKeys: ClientKey[];
}

const listeners = new Set<() => void>();
let cache: { raw: string; value: Credentials } | null = null;

function parseClientKeys(raw: string | null): ClientKey[] {
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed.filter(
      (k): k is ClientKey =>
        typeof k === 'object' &&
        k !== null &&
        typeof (k as ClientKey).label === 'string' &&
        typeof (k as ClientKey).key === 'string',
    );
  } catch {
    return [];
  }
}

export function readCredentials(): Credentials {
  const admin = sessionStorage.getItem(ADMIN_KEY_STORAGE);
  const clients = sessionStorage.getItem(CLIENT_KEYS_STORAGE);
  const raw = JSON.stringify([admin, clients]);
  if (cache?.raw !== raw) {
    cache = { raw, value: { adminKey: admin || null, clientKeys: parseClientKeys(clients) } };
  }
  return cache.value;
}

function notify() {
  for (const listener of listeners) listener();
}

export function setAdminKey(key: string | null) {
  const trimmed = key?.trim();
  if (trimmed) sessionStorage.setItem(ADMIN_KEY_STORAGE, trimmed);
  else sessionStorage.removeItem(ADMIN_KEY_STORAGE);
  notify();
}

/** Adds or replaces the key stored under this label. */
export function saveClientKey(label: string, key: string) {
  const others = readCredentials().clientKeys.filter((k) => k.label !== label);
  sessionStorage.setItem(
    CLIENT_KEYS_STORAGE,
    JSON.stringify([...others, { label: label.trim(), key: key.trim() }]),
  );
  notify();
}

export function removeClientKey(label: string) {
  const rest = readCredentials().clientKeys.filter((k) => k.label !== label);
  if (rest.length) sessionStorage.setItem(CLIENT_KEYS_STORAGE, JSON.stringify(rest));
  else sessionStorage.removeItem(CLIENT_KEYS_STORAGE);
  notify();
}

export function clearCredentials() {
  sessionStorage.removeItem(ADMIN_KEY_STORAGE);
  sessionStorage.removeItem(CLIENT_KEYS_STORAGE);
  notify();
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  const onStorage = (e: StorageEvent) => {
    if (e.key === ADMIN_KEY_STORAGE || e.key === CLIENT_KEYS_STORAGE) listener();
  };
  window.addEventListener('storage', onStorage);
  return () => {
    listeners.delete(listener);
    window.removeEventListener('storage', onStorage);
  };
}

export function useCredentials(): Credentials {
  return useSyncExternalStore(subscribe, readCredentials);
}

/** "mcp_abcd...wxyz": enough to tell keys apart on screen without showing them. */
export function maskKey(key: string): string {
  return key.length <= 12 ? '****' : `${key.slice(0, 6)}...${key.slice(-4)}`;
}
