// Maps HTTP failures to an ApiProblem using the gateway error body and the
// Retry-After header.
//
// Author: Animesh Kumar Dubey

import { HttpErrorResponse } from '@angular/common/http';
import { GatewayErrorBody } from './api.models';

/** An API failure reduced to what the UI shows. */
export interface ApiProblem {
  status: number;
  /** The gateway's machine readable code (for example `model_not_allowed`), or a UI code. */
  code: string;
  message: string;
  details: string[];
  /** Seconds from the Retry-After header of a 429, when present. */
  retryAfterSeconds: number | null;
}

function isGatewayError(body: unknown): body is GatewayErrorBody {
  return (
    typeof body === 'object' &&
    body !== null &&
    typeof (body as GatewayErrorBody).error === 'string' &&
    typeof (body as GatewayErrorBody).message === 'string'
  );
}

/**
 * Maps an HTTP failure to an {@link ApiProblem}. A JSON error body from the gateway is used as is; anything else
 * (no response at all, or an HTML page from the proxy) means the gateway API could not be reached.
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
  if (isGatewayError(error.error)) {
    return {
      status: error.status,
      code: error.error.error,
      message: error.error.message,
      details: error.error.details ?? [],
      retryAfterSeconds,
    };
  }
  if (error.status === 0 || error.status === 502 || error.status === 503 || error.status === 504) {
    return {
      status: error.status,
      code: 'api_unreachable',
      message:
        'The gateway API is not reachable' +
        (error.status ? ` (HTTP ${error.status})` : '') +
        '. Check that the backend is running.',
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
