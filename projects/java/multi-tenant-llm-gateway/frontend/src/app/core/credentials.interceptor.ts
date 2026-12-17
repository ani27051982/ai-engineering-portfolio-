// HTTP interceptor that adds the tenant or admin key header to requests for the
// console's own API.
//
// Author: Animesh Kumar Dubey

import { HttpInterceptorFn } from '@angular/common/http';
import { inject } from '@angular/core';
import { API_BASE } from './gateway-api.service';
import { CredentialsStore } from './credentials.store';

/**
 * Adds the tenant key (X-Api-Key) to tenant endpoints and the admin key (X-Admin-Key) to /v1/admin endpoints. Only
 * requests to this console's own API path get a key, so it can never leak to another origin.
 */
export const credentialsInterceptor: HttpInterceptorFn = (req, next) => {
  if (!req.url.startsWith(API_BASE + '/')) {
    return next(req);
  }
  const credentials = inject(CredentialsStore);
  const admin = req.url.startsWith(API_BASE + '/v1/admin/');
  const header = admin ? 'X-Admin-Key' : 'X-Api-Key';
  const key = admin ? credentials.adminKey() : credentials.apiKey();
  // A key set on the request itself (checking a new key before it is kept) wins over the stored one.
  if (!key || req.headers.has(header)) {
    return next(req);
  }
  return next(req.clone({ setHeaders: { [header]: key } }));
};
