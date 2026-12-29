// Angular routes for the live decisions, scoring, review queue and model pages,
// each loaded lazily, and the role that two of them need.
//
// Author: Animesh Kumar Dubey

import { Routes } from '@angular/router';
import { Role } from './core/api.models';

/** What a page that not everybody may open says about itself; the shell reads it. */
export interface PageNeeds {
  needsRole?: Role;
}

const needs = (needsRole: Role): PageNeeds & Record<string, unknown> => ({ needsRole });

export const routes: Routes = [
  { path: '', pathMatch: 'full', redirectTo: 'live' },
  {
    path: 'live',
    title: 'Live decisions · Fraud Operations',
    loadComponent: () => import('./features/live/live').then((m) => m.LivePage),
  },
  {
    path: 'score',
    title: 'Score a transaction · Fraud Operations',
    data: needs('admin'),
    loadComponent: () => import('./features/score/score').then((m) => m.ScorePage),
  },
  {
    path: 'reviews',
    title: 'Review queue · Fraud Operations',
    data: needs('analyst'),
    loadComponent: () => import('./features/reviews/reviews').then((m) => m.ReviewsPage),
  },
  {
    path: 'model',
    title: 'Model and rules · Fraud Operations',
    loadComponent: () => import('./features/model/model').then((m) => m.ModelPage),
  },
  { path: '**', redirectTo: 'live' },
];
