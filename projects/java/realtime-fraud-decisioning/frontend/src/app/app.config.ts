// Angular application config providing the router with input binding, the fetch
// HTTP client with its check for an ended sign-in, and error listeners.
//
// Author: Animesh Kumar Dubey

import { provideHttpClient, withFetch, withInterceptors } from '@angular/common/http';
import { ApplicationConfig, provideBrowserGlobalErrorListeners } from '@angular/core';
import { provideRouter, withComponentInputBinding } from '@angular/router';
import { endedSignIn } from './core/session';
import { routes } from './app.routes';

export const appConfig: ApplicationConfig = {
  providers: [
    provideBrowserGlobalErrorListeners(),
    provideRouter(routes, withComponentInputBinding()),
    provideHttpClient(withFetch(), withInterceptors([endedSignIn])),
  ],
};
