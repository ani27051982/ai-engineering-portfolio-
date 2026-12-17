// Angular routes for the live decisions, scoring, review queue and model pages,
// each loaded lazily.
//
// Author: Animesh Kumar Dubey

import { Routes } from '@angular/router';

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
    loadComponent: () => import('./features/score/score').then((m) => m.ScorePage),
  },
  {
    path: 'reviews',
    title: 'Review queue · Fraud Operations',
    loadComponent: () => import('./features/reviews/reviews').then((m) => m.ReviewsPage),
  },
  {
    path: 'model',
    title: 'Model and rules · Fraud Operations',
    loadComponent: () => import('./features/model/model').then((m) => m.ModelPage),
  },
  { path: '**', redirectTo: 'live' },
];
