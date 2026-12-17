// Root shell component with the side navigation and a disconnect action that
// clears the keys.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, inject } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatListModule } from '@angular/material/list';
import { MatSidenavModule } from '@angular/material/sidenav';
import { MatToolbarModule } from '@angular/material/toolbar';
import { MatTooltipModule } from '@angular/material/tooltip';
import { Router, RouterLink, RouterLinkActive, RouterOutlet } from '@angular/router';
import { CredentialsStore } from './core/credentials.store';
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
    MatButtonModule,
    MatTooltipModule,
    Icon,
  ],
  templateUrl: './app.html',
  styleUrl: './app.scss',
})
export class App {
  protected readonly credentials = inject(CredentialsStore);
  private readonly router = inject(Router);

  protected readonly nav: NavItem[] = [
    { path: '/overview', label: 'Overview', icon: 'dashboard' },
    { path: '/playground', label: 'Playground', icon: 'chat' },
    { path: '/documents', label: 'Documents', icon: 'description' },
    { path: '/usage', label: 'Usage and billing', icon: 'list' },
    { path: '/admin', label: 'Admin', icon: 'shield' },
    { path: '/connect', label: 'API keys', icon: 'key' },
  ];

  protected disconnect(): void {
    this.credentials.clear();
    void this.router.navigate(['/connect']);
  }
}
