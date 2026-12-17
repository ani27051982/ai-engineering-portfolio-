// Test helpers that render a page with the real interceptor and a mocked
// backend.
//
// Author: Animesh Kumar Dubey

import { provideHttpClient, withInterceptors } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { Type } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { credentialsInterceptor } from '../app/core/credentials.interceptor';
import { CredentialsStore } from '../app/core/credentials.store';

export interface Harness<T> {
  fixture: ComponentFixture<T>;
  http: HttpTestingController;
  el: HTMLElement;
  /**
   * Runs effects (resources issue their requests), delivers flushed responses and re-renders. It does not wait for
   * stability, because a pending mocked request would keep the app unstable.
   */
  settle: () => Promise<void>;
}

/** Renders a page with the real interceptor and a mocked backend. */
export async function render<T>(
  component: Type<T>,
  options: { apiKey?: string; adminKey?: string } = {},
): Promise<Harness<T>> {
  sessionStorage.clear();
  TestBed.configureTestingModule({
    imports: [component],
    providers: [
      provideRouter([]),
      provideHttpClient(withInterceptors([credentialsInterceptor])),
      provideHttpClientTesting(),
    ],
  });
  const credentials = TestBed.inject(CredentialsStore);
  if (options.apiKey) {
    credentials.setApiKey(options.apiKey);
  }
  if (options.adminKey) {
    credentials.setAdminKey(options.adminKey);
  }
  const fixture = TestBed.createComponent(component);
  const http = TestBed.inject(HttpTestingController);
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      TestBed.tick();
      await Promise.resolve();
    }
    fixture.detectChanges();
  };
  await settle();
  return { fixture, http, el: fixture.nativeElement as HTMLElement, settle };
}

export function text(el: HTMLElement): string {
  return (el.textContent ?? '').replace(/\s+/g, ' ').trim();
}

export function byTestId<E extends HTMLElement = HTMLElement>(el: HTMLElement, id: string): E {
  const found = el.querySelector<E>(`[data-testid="${id}"]`);
  if (!found) {
    throw new Error(`No element with data-testid="${id}"`);
  }
  return found;
}

/** Sets an input or textarea value the way a user would, so Angular forms see it. */
export function typeInto(input: HTMLInputElement | HTMLTextAreaElement, value: string): void {
  input.value = value;
  input.dispatchEvent(new Event('input'));
}
