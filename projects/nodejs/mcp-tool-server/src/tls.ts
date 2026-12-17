// Author: Animesh Kumar Dubey

/**
 * TLS helpers shared by the Postgres, Redis and Kafka settings. A CA setting (DATABASE_CA_CERT,
 * REDIS_CA_CERT, KAFKA_SSL_CA_LOCATION) holds either the PEM text itself, as the cloud secret stores
 * deliver it (Memorystore's server CA arrives in REDIS_CA_CERT), or the path of a PEM file mounted
 * into the pod.
 */
import { readFileSync } from 'node:fs';

/** PEM text as given, or the contents of the file the value names. Throws a message naming the variable. */
export function readPem(name: string, value: string | undefined): string | undefined {
  const raw = value?.trim();
  if (!raw) return undefined;
  if (raw.includes('-----BEGIN ')) return raw;
  let text: string;
  try {
    text = readFileSync(raw, 'utf8');
  } catch (err) {
    throw new Error(`${name} must be PEM text or the path of a PEM file; cannot read "${raw}": ${err instanceof Error ? err.message : String(err)}`);
  }
  if (!text.includes('-----BEGIN ')) throw new Error(`${name} names "${raw}", which holds no PEM certificate`);
  return text;
}
