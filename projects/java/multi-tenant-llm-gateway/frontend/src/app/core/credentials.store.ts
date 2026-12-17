// Signal store for the tenant API key and admin key, kept in sessionStorage for
// the tab.
//
// Author: Animesh Kumar Dubey

import { Injectable, computed, signal } from '@angular/core';

const API_KEY = 'gateway-console.apiKey';
const ADMIN_KEY = 'gateway-console.adminKey';

function read(key: string): string {
  try {
    return globalThis.sessionStorage?.getItem(key) ?? '';
  } catch {
    return '';
  }
}

function write(key: string, value: string): void {
  try {
    if (value) {
      globalThis.sessionStorage?.setItem(key, value);
    } else {
      globalThis.sessionStorage?.removeItem(key);
    }
  } catch {
    // Storage can be unavailable (private mode, disabled cookies); the key then lives in memory only.
  }
}

/**
 * The tenant API key and the optional admin key. They are kept in sessionStorage, so they last for this browser tab
 * only and are never written into the build or sent anywhere but this console's own `/api` path.
 */
@Injectable({ providedIn: 'root' })
export class CredentialsStore {
  private readonly apiKeyState = signal(read(API_KEY));
  private readonly adminKeyState = signal(read(ADMIN_KEY));

  readonly apiKey = this.apiKeyState.asReadonly();
  readonly adminKey = this.adminKeyState.asReadonly();
  readonly hasApiKey = computed(() => this.apiKeyState().length > 0);
  readonly hasAdminKey = computed(() => this.adminKeyState().length > 0);

  setApiKey(value: string): void {
    const trimmed = value.trim();
    write(API_KEY, trimmed);
    this.apiKeyState.set(trimmed);
  }

  setAdminKey(value: string): void {
    const trimmed = value.trim();
    write(ADMIN_KEY, trimmed);
    this.adminKeyState.set(trimmed);
  }

  clear(): void {
    this.setApiKey('');
    this.setAdminKey('');
  }
}
