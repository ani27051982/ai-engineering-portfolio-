// Tests for the credentials store: sessionStorage only, replace and remove, and
// key masking.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';
import {
  ADMIN_KEY_STORAGE,
  CLIENT_KEYS_STORAGE,
  clearCredentials,
  maskKey,
  readCredentials,
  removeClientKey,
  saveClientKey,
  setAdminKey,
} from './credentials';

describe('credentials', () => {
  it('keeps keys in sessionStorage only', () => {
    setAdminKey('  admin-key-value  ');
    saveClientKey('ops', 'client-key-value');
    expect(sessionStorage.getItem(ADMIN_KEY_STORAGE)).toBe('admin-key-value');
    expect(JSON.parse(sessionStorage.getItem(CLIENT_KEYS_STORAGE) ?? '[]')).toEqual([
      { label: 'ops', key: 'client-key-value' },
    ]);
    expect(localStorage.length).toBe(0);
    expect(readCredentials()).toEqual({
      adminKey: 'admin-key-value',
      clientKeys: [{ label: 'ops', key: 'client-key-value' }],
    });
  });

  it('replaces a key with the same label, removes and clears', () => {
    saveClientKey('ops', 'first');
    saveClientKey('reader', 'second');
    saveClientKey('ops', 'third');
    expect(readCredentials().clientKeys).toEqual([
      { label: 'reader', key: 'second' },
      { label: 'ops', key: 'third' },
    ]);
    removeClientKey('reader');
    expect(readCredentials().clientKeys).toEqual([{ label: 'ops', key: 'third' }]);
    setAdminKey('x');
    clearCredentials();
    expect(readCredentials()).toEqual({ adminKey: null, clientKeys: [] });
  });

  it('ignores malformed stored data and masks keys for display', () => {
    sessionStorage.setItem(CLIENT_KEYS_STORAGE, '{"not":"a list"}');
    expect(readCredentials().clientKeys).toEqual([]);
    expect(maskKey('mcp_cQO1A3fEcUHZoACpivcYJxbe')).toBe('mcp_cQ...Jxbe');
    expect(maskKey('short')).toBe('****');
  });
});
