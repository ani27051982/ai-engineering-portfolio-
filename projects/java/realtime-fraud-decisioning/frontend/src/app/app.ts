// Angular root component with the toolbar, side navigation and router outlet
// for the fraud operations app.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component } from '@angular/core';
import { MatListModule } from '@angular/material/list';
import { MatSidenavModule } from '@angular/material/sidenav';
import { MatToolbarModule } from '@angular/material/toolbar';
import { RouterLink, RouterLinkActive, RouterOutlet } from '@angular/router';
import { Icon, IconName } from './shared/icon';

interface NavItem {
  path: string;
  label: string;
  icon: IconName;
}

@Component({
  selector: 'app-root',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    RouterOutlet,
    RouterLink,
    RouterLinkActive,
    MatToolbarModule,
    MatSidenavModule,
    MatListModule,
    Icon,
  ],
  templateUrl: './app.html',
  styleUrl: './app.scss',
})
export class App {
  protected readonly nav: NavItem[] = [
    { path: '/live', label: 'Live decisions', icon: 'bolt' },
    { path: '/score', label: 'Score a transaction', icon: 'send' },
    { path: '/reviews', label: 'Review queue', icon: 'inbox' },
    { path: '/model', label: 'Model and rules', icon: 'tune' },
  ];
}
