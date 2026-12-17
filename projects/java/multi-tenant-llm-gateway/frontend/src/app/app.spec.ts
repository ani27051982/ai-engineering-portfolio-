// Tests for the app shell: navigation rendering and forgetting stored keys.
//
// Author: Animesh Kumar Dubey

import { TestBed } from '@angular/core/testing';
import { Router, provideRouter } from '@angular/router';
import { App } from './app';
import { CredentialsStore } from './core/credentials.store';
import { byTestId } from '../testing/test-setup';

describe('App shell', () => {
  beforeEach(() => {
    sessionStorage.clear();
    TestBed.configureTestingModule({ imports: [App], providers: [provideRouter([])] });
  });

  it('renders the navigation', async () => {
    const fixture = TestBed.createComponent(App);
    await fixture.whenStable();
    const links = Array.from(
      (fixture.nativeElement as HTMLElement).querySelectorAll('nav a, mat-nav-list a'),
    );
    expect(links.map((a) => a.textContent?.trim())).toEqual([
      'Overview',
      'Playground',
      'Documents',
      'Usage and billing',
      'Admin',
      'API keys',
    ]);
  });

  it('forgets the stored keys and returns to the connect page', async () => {
    const credentials = TestBed.inject(CredentialsStore);
    credentials.setApiKey('k');
    credentials.setAdminKey('a');
    const navigate = vi.spyOn(TestBed.inject(Router), 'navigate').mockResolvedValue(true);
    const fixture = TestBed.createComponent(App);
    await fixture.whenStable();
    const el = fixture.nativeElement as HTMLElement;
    byTestId<HTMLButtonElement>(el, 'forget-keys').click();
    expect(credentials.hasApiKey()).toBe(false);
    expect(credentials.hasAdminKey()).toBe(false);
    expect(navigate).toHaveBeenCalledWith(['/connect']);
  });
});
