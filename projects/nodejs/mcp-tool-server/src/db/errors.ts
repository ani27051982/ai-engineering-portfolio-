// Author: Animesh Kumar Dubey

/** Tells a value Postgres will never accept from a database that cannot answer right now. */

/**
 * True for SQLSTATE classes 22 (data exception: a NUL character, a number out of range) and 23
 * (constraint violation): the same statement fails again however often it is tried. Everything else,
 * a refused connection, a timeout, a server shutting down, says nothing about the value.
 */
export function isDataError(err: unknown): boolean {
  const code = (err as { code?: unknown } | null)?.code;
  return typeof code === 'string' && /^2[23][0-9A-Z]{3}$/.test(code);
}
