// Maps HTTP failures to an ApiProblem, reading problem details bodies or
// reporting an unreachable API.
//
// Author: Animesh Kumar Dubey

import { HttpErrorResponse } from '@angular/common/http';
import { ProblemBody } from './api.models';

/** An API failure reduced to what the UI shows. */
export interface ApiProblem {
  status: number;
  /** The problem title (for example `Conflict`), or a UI code such as `api_unreachable`. */
  code: string;
  message: string;
  /** Field errors of a 400, as "field: message". */
  details: string[];
  retryAfterSeconds: number | null;
}

function isProblem(body: unknown): body is ProblemBody {
  return (
    typeof body === 'object' &&
    body !== null &&
    (typeof (body as ProblemBody).detail === 'string' ||
      typeof (body as ProblemBody).title === 'string')
  );
}

/**
 * Maps an HTTP failure to an {@link ApiProblem}. A problem details body from the service is used as is; anything else
 * (no response at all, or an HTML page from the proxy) means the API could not be reached.
 */
export function toApiProblem(error: unknown): ApiProblem {
  if (!(error instanceof HttpErrorResponse)) {
    return {
      status: 0,
      code: 'client_error',
      message: error instanceof Error ? error.message : 'Unexpected error',
      details: [],
      retryAfterSeconds: null,
    };
  }
  const retryAfter = Number(error.headers?.get('Retry-After'));
  const retryAfterSeconds = Number.isFinite(retryAfter) && retryAfter > 0 ? retryAfter : null;
  if (isProblem(error.error)) {
    const body = error.error;
    return {
      status: error.status,
      code: body.title ?? 'http_' + error.status,
      message: body.detail ?? body.title ?? error.message,
      details: (body.errors ?? []).map((e) => `${e.field}: ${e.message}`),
      retryAfterSeconds,
    };
  }
  if (error.status === 0 || error.status === 502 || error.status === 503 || error.status === 504) {
    return {
      status: error.status,
      code: 'api_unreachable',
      message:
        'The fraud decisioning API is not reachable' +
        (error.status ? ` (HTTP ${error.status})` : '') +
        '. Check that the service is running.',
      details: [],
      retryAfterSeconds,
    };
  }
  return {
    status: error.status,
    code: 'http_' + error.status,
    message: error.message,
    details: [],
    retryAfterSeconds,
  };
}
