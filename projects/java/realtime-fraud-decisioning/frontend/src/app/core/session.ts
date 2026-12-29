// Who is signed in, the start and the end of a sign-in, and the interceptor
// that notices on any request that the sign-in has ended.
//
// Author: Animesh Kumar Dubey

import { HttpClient, HttpErrorResponse, HttpInterceptorFn } from '@angular/common/http';
import { Injectable, computed, inject, signal } from '@angular/core';
import { tap } from 'rxjs';
import { ApiProblem, toApiProblem } from './api-error';
import { Me, Role } from './api.models';
import { API_BASE } from './fraud-api.service';

const PEOPLE: readonly Role[] = ['viewer', 'analyst', 'admin'];

/** Why nobody is signed in: never was, signed out, signed out here but not in Keycloak, or it ended. */
export type SignedOut = 'nobody' | 'signed-out' | 'signed-out-here' | 'ended';

/** The gateway goes to Keycloak from here and comes back to the same page. */
export function signInAddress(returnTo: string): string {
  return '/auth/sign-in?returnTo=' + encodeURIComponent(returnTo);
}

/**
 * The person on the page. The roles only decide what the page offers: what somebody may really do is decided by the
 * service, for every request.
 */
@Injectable({ providedIn: 'root' })
export class Session {
  private readonly http = inject(HttpClient);

  /** Null until the service has answered, and while nobody is signed in. */
  readonly me = signal<Me | null>(null);
  /** Null while somebody is signed in or the service has not answered yet. */
  readonly signedOut = signal<SignedOut | null>(null);
  readonly problem = signal<ApiProblem | null>(null);
  readonly leaving = signal(false);
  readonly leavingFailed = signal(false);

  /** False for an account that may see nothing here yet. */
  readonly hasRole = computed(() => PEOPLE.some((role) => this.may(role)));

  may(role: Role): boolean {
    return this.me()?.roles.includes(role) ?? false;
  }

  load(): void {
    this.problem.set(null);
    this.http.get<Me>(API_BASE + '/v1/me').subscribe({
      next: (me) => this.enter(me),
      error: (error: unknown) => {
        const problem = toApiProblem(error);
        if (problem.status === 401) {
          this.leave('nobody');
        } else {
          this.problem.set(problem);
        }
      },
    });
  }

  enter(me: Me): void {
    this.me.set(me);
    this.signedOut.set(null);
  }

  /** Takes every page away, and with it everything that was read for this person. */
  leave(why: SignedOut): void {
    this.me.set(null);
    this.signedOut.set(why);
  }

  /** Angular adds the anti-forgery header from the gateway's cookie, which another site cannot do. */
  signOut(): void {
    this.leaving.set(true);
    this.leavingFailed.set(false);
    this.http.post<{ signedOutEverywhere?: boolean }>('/auth/sign-out', null).subscribe({
      next: (answer) => {
        this.leaving.set(false);
        this.leave(answer.signedOutEverywhere === false ? 'signed-out-here' : 'signed-out');
      },
      error: (error: unknown) => {
        this.leaving.set(false);
        if (toApiProblem(error).status === 401) {
          this.leave('signed-out'); // it had ended by itself
        } else {
          this.leavingFailed.set(true);
        }
      },
    });
  }
}

/** A 401 on any request of a page means that the sign-in has ended. */
export const endedSignIn: HttpInterceptorFn = (request, next) => {
  const session = inject(Session);
  return next(request).pipe(
    tap({
      error: (error: unknown) => {
        if (error instanceof HttpErrorResponse && error.status === 401 && session.me()) {
          if (request.url.startsWith(API_BASE)) {
            session.leave('ended');
          }
        }
      },
    }),
  );
};
