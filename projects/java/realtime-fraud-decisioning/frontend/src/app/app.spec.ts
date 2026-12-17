// Tests that the app shell renders the four navigation links and the synthetic
// data notice.
//
// Author: Animesh Kumar Dubey

import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { App } from './app';

describe('App shell', () => {
  it('renders the navigation and marks the data as synthetic', async () => {
    TestBed.configureTestingModule({ imports: [App], providers: [provideRouter([])] });
    const fixture = TestBed.createComponent(App);
    await fixture.whenStable();
    const el = fixture.nativeElement as HTMLElement;
    expect(
      Array.from(el.querySelectorAll('mat-nav-list a')).map((a) => a.textContent?.trim()),
    ).toEqual(['Live decisions', 'Score a transaction', 'Review queue', 'Model and rules']);
    expect(el.textContent).toContain('Synthetic transactions only');
  });
});
