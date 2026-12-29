// Test helpers that render a page against a mocked HTTP backend and query or
// type into its elements.
//
// Author: Animesh Kumar Dubey

import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { Type } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { Me } from '../app/core/api.models';
import { Session } from '../app/core/session';
import { LOCAL_USER } from './fixtures';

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

/** Renders a page against a mocked backend, for the local user with every role unless the test names somebody. */
export async function render<T>(component: Type<T>, me: Me = LOCAL_USER): Promise<Harness<T>> {
  TestBed.configureTestingModule({
    imports: [component],
    providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
  });
  TestBed.inject(Session).enter(me);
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

export function text(el: Element): string {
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

export function buttonByText(el: HTMLElement, label: string): HTMLButtonElement {
  const found = Array.from(el.querySelectorAll('button')).find((b) =>
    (b.textContent ?? '').includes(label),
  );
  if (!found) {
    throw new Error(`No button with text "${label}"`);
  }
  return found;
}
