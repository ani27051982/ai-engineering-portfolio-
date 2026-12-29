// Angular root component: asks who is signed in, offers to sign in when nobody
// is, and shows the toolbar, the pages of the person's roles and the page.
//
// Author: Animesh Kumar Dubey

import { Location } from '@angular/common';
import { ChangeDetectionStrategy, Component, computed, inject } from '@angular/core';
import { toSignal } from '@angular/core/rxjs-interop';
import { MatButtonModule } from '@angular/material/button';
import { MatListModule } from '@angular/material/list';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { MatSidenavModule } from '@angular/material/sidenav';
import { MatToolbarModule } from '@angular/material/toolbar';
import { NavigationEnd, Router, RouterLink, RouterLinkActive, RouterOutlet } from '@angular/router';
import { filter, map, startWith } from 'rxjs';
import { PageNeeds } from './app.routes';
import { Role } from './core/api.models';
import { Session, SignedOut, signInAddress } from './core/session';
import { Icon, IconName } from './shared/icon';
import { Problem } from './shared/problem';

interface NavItem {
  path: string;
  label: string;
  icon: IconName;
  needsRole?: Role;
}

const NAV: NavItem[] = [
  { path: '/live', label: 'Live decisions', icon: 'bolt' },
  { path: '/score', label: 'Score a transaction', icon: 'send', needsRole: 'admin' },
  { path: '/reviews', label: 'Review queue', icon: 'inbox', needsRole: 'analyst' },
  { path: '/model', label: 'Model and rules', icon: 'tune' },
];

const WHY: Record<SignedOut, string> = {
  nobody: 'Sign in to see decisions and the review queue.',
  'signed-out': 'You are signed out.',
  'signed-out-here':
    'You are signed out here, but the sign-in page could not be told. On a shared computer, close the browser too.',
  ended: 'Your sign-in has ended. Sign in again to go on where you were.',
};

@Component({
  selector: 'app-root',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    RouterOutlet,
    RouterLink,
    RouterLinkActive,
    MatButtonModule,
    MatToolbarModule,
    MatProgressBarModule,
    MatSidenavModule,
    MatListModule,
    Icon,
    Problem,
  ],
  templateUrl: './app.html',
  styleUrl: './app.scss',
})
export class App {
  private readonly router = inject(Router);
  private readonly location = inject(Location);
  protected readonly session = inject(Session);

  protected readonly nav = computed(() =>
    NAV.filter((item) => !item.needsRole || this.session.may(item.needsRole)),
  );

  private readonly pageNeeds = toSignal(
    this.router.events.pipe(
      filter((event) => event instanceof NavigationEnd),
      startWith(null), // the page may be open already
      map(() => {
        const page = this.router.routerState.snapshot.root.firstChild;
        return (page?.data as PageNeeds | undefined)?.needsRole;
      }),
    ),
  );
  /** The role that the open page needs and the person does not have. */
  protected readonly missingRole = computed(() => {
    const role = this.pageNeeds();
    return role && !this.session.may(role) ? role : null;
  });

  protected readonly start = computed(() => {
    const why = this.session.signedOut();
    return why
      ? { why: WHY[why], address: signInAddress(why === 'signed-out' ? '/' : this.here()) }
      : null;
  });

  constructor() {
    this.session.load();
  }

  private here(): string {
    return this.location.path() || '/';
  }
}
