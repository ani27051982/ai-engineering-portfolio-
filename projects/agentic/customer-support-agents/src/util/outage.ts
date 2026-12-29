// Author: Animesh Kumar Dubey

/**
 * Tells "the database or Redis cannot be reached right now" apart from every other failure. The worker
 * waits an outage out without using up a message's attempts; a turn that itself is broken is not an
 * outage, however often it fails.
 */
const NODE_CODES = new Set([
  "ECONNREFUSED",
  "ECONNRESET",
  "ECONNABORTED",
  "EPIPE",
  "ETIMEDOUT",
  "ENOTFOUND",
  "EAI_AGAIN",
  "EHOSTUNREACH",
  "ENETUNREACH",
]);
// Postgres: connection exceptions (08), insufficient resources (53), shutdown and starting up (57P0x),
// statement timeout (57014), lock timeout (55P03), serialization failure and deadlock (40).
const PG_STATE = /^(08...|53...|57P0.|57014|55P03|40001|40P01|25P03)$/;
// pg and ioredis errors that carry no code.
const MESSAGES =
  /^(Connection terminated|timeout exceeded when trying to connect|Query read timeout|Client has encountered a connection error|Connection is closed|Command timed out|Reached the max retries per request|LOADING |READONLY |MASTERDOWN |CLUSTERDOWN )/;

export function isStoreOutage(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const code = (err as { code?: unknown }).code;
  if (typeof code === "string" && (NODE_CODES.has(code) || PG_STATE.test(code))) return true;
  if (MESSAGES.test(err.message)) return true;
  if (err instanceof AggregateError) return err.errors.some(isStoreOutage);
  return err.cause !== undefined && isStoreOutage(err.cause);
}
