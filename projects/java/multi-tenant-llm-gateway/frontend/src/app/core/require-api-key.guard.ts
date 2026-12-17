// Route guard that sends visitors without an API key to the connect page.
//
// Author: Animesh Kumar Dubey

import { inject } from '@angular/core';
import { CanActivateFn, Router } from '@angular/router';
import { CredentialsStore } from './credentials.store';

/** Tenant pages need an API key; without one the user is sent to the connect page first. */
export const requireApiKey: CanActivateFn = (_route, state) => {
  if (inject(CredentialsStore).hasApiKey()) {
    return true;
  }
  return inject(Router).createUrlTree(['/connect'], { queryParams: { next: state.url } });
};
