// Tests for the client registry: key hashing, authentication, disabled clients
// and bearer parsing.
//
// Author: Animesh Kumar Dubey

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { bearerToken, ClientRegistry, hashKey, loadClients, parseClients } from '../src/clients.js';
import { OPS_KEY, READER_KEY, RETIRED_KEY, testClients } from './helpers.js';

describe('client registry', () => {
  it('hashes keys with SHA-256', () => {
    expect(hashKey('abc')).toBe('ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad');
  });

  it('authenticates a registered key and rejects anything else', () => {
    const registry = new ClientRegistry(testClients());
    expect(registry.authenticate(READER_KEY)?.clientId).toBe('reader');
    expect(registry.authenticate(OPS_KEY)?.scopes.has('incidents:write')).toBe(true);
    expect(registry.authenticate('test-reader-key-0009')).toBeUndefined();
    expect(registry.authenticate('')).toBeUndefined();
  });

  it('rejects the key of a disabled client', () => {
    expect(new ClientRegistry(testClients()).authenticate(RETIRED_KEY)).toBeUndefined();
  });

  it('refuses a clients file that holds a plaintext key or duplicate ids', () => {
    const plain = [{ ...testClients()[0], keySha256: 'my-plaintext-key' }];
    expect(() => parseClients({ clients: plain })).toThrow(/SHA-256 hex digest/);
    const dup = [testClients()[0], { ...testClients()[1], id: 'reader' }];
    expect(() => parseClients({ clients: dup })).toThrow(/duplicate client id reader/);
  });

  it('parses only well-formed bearer headers', () => {
    expect(bearerToken('Bearer abcdefgh123')).toBe('abcdefgh123');
    expect(bearerToken(undefined)).toBeUndefined();
    expect(bearerToken('Basic abcdefgh123')).toBeUndefined();
    expect(bearerToken('Bearer ')).toBeUndefined();
    expect(bearerToken('Bearer short')).toBeUndefined();
  });

  it('ships a clients file with hashes only, matching the README demo keys', () => {
    const clients = loadClients('config/clients.json');
    expect(clients.map((c) => c.id)).toEqual(['assistant-readonly', 'ops-assistant', 'retired-bot']);
    expect(readFileSync('config/clients.json', 'utf8')).not.toMatch(/mcp_[A-Za-z0-9_-]{20,}/);
    const readme = readFileSync('README.md', 'utf8');
    const keys = [...readme.matchAll(/(READER|OPS)_KEY=(mcp_[A-Za-z0-9_-]+)/g)].map((m) => m[2]!);
    const registry = new ClientRegistry(clients);
    expect(keys.map((k) => registry.authenticate(k)?.clientId)).toEqual(['assistant-readonly', 'ops-assistant']);
  });
});
