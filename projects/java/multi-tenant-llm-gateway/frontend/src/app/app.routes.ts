// Route table for the gateway console pages, with the API key guard on tenant
// pages.
//
// Author: Animesh Kumar Dubey

import { Routes } from '@angular/router';
import { requireApiKey } from './core/require-api-key.guard';

export const routes: Routes = [
  { path: '', pathMatch: 'full', redirectTo: 'overview' },
  {
    path: 'connect',
    title: 'Connect · Gateway Console',
    loadComponent: () => import('./features/connect/connect').then((m) => m.ConnectPage),
  },
  {
    path: 'overview',
    title: 'Overview · Gateway Console',
    canActivate: [requireApiKey],
    loadComponent: () => import('./features/overview/overview').then((m) => m.OverviewPage),
  },
  {
    path: 'playground',
    title: 'Playground · Gateway Console',
    canActivate: [requireApiKey],
    loadComponent: () => import('./features/playground/playground').then((m) => m.PlaygroundPage),
  },
  {
    path: 'documents',
    title: 'Documents · Gateway Console',
    canActivate: [requireApiKey],
    loadComponent: () => import('./features/documents/documents').then((m) => m.DocumentsPage),
  },
  {
    path: 'usage',
    title: 'Usage · Gateway Console',
    canActivate: [requireApiKey],
    loadComponent: () => import('./features/usage/usage').then((m) => m.UsagePage),
  },
  {
    path: 'admin',
    title: 'Admin · Gateway Console',
    loadComponent: () => import('./features/admin/admin').then((m) => m.AdminPage),
  },
  { path: '**', redirectTo: 'overview' },
];
