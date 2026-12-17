// Author: Animesh Kumar Dubey

/**
 * Client registry: who may connect, with which scopes and rate limits.
 *
 * API keys are never stored. The clients file holds the SHA-256 hex digest of each key,
 * and a presented key is hashed and compared against every registered digest in constant time.
 */
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { z } from 'zod';

export const SCOPES = [
  'runbooks:read',
  'status:read',
  'metrics:read',
  'incidents:read',
  'incidents:write',
] as const;
export type Scope = (typeof SCOPES)[number];

const rateLimitSchema = z
  .object({
    capacity: z.number().positive().max(10_000),
    refillPerSecond: z.number().positive().max(10_000),
  })
  .strict();
export type RateLimitConfig = z.infer<typeof rateLimitSchema>;

export const clientSchema = z
  .object({
    id: z.string().regex(/^[a-z0-9][a-z0-9-]{1,62}$/, 'lowercase letters, digits and dashes'),
    description: z.string().max(200).default(''),
    keySha256: z.string().regex(/^[0-9a-f]{64}$/, 'must be a SHA-256 hex digest, not a plaintext key'),
    scopes: z.array(z.enum(SCOPES)).min(1),
    allowedTools: z.array(z.string()).optional(),
    disabled: z.boolean().default(false),
    rateLimit: rateLimitSchema.optional(),
    toolRateLimits: z.record(z.string(), rateLimitSchema).default({}),
  })
  .strict();

const clientsFileSchema = z
  .object({ clients: z.array(clientSchema).min(1) })
  .strict()
  .superRefine((file, ctx) => {
    const ids = new Set<string>();
    const hashes = new Set<string>();
    for (const c of file.clients) {
      if (ids.has(c.id)) ctx.addIssue({ code: 'custom', message: `duplicate client id ${c.id}` });
      if (hashes.has(c.keySha256)) ctx.addIssue({ code: 'custom', message: `client ${c.id} reuses another client's key` });
      ids.add(c.id);
      hashes.add(c.keySha256);
    }
  });

export type ClientConfig = z.infer<typeof clientSchema>;

/** The authenticated caller, passed to every tool call. */
export interface Principal {
  clientId: string;
  scopes: ReadonlySet<Scope>;
  allowedTools?: ReadonlySet<string>;
  rateLimit?: RateLimitConfig;
  toolRateLimits: Readonly<Record<string, RateLimitConfig>>;
}

export function hashKey(key: string): string {
  return createHash('sha256').update(key, 'utf8').digest('hex');
}

/** A new random key: 32 bytes of entropy, prefixed so it is easy to spot in secret scanners. */
export function generateKey(): string {
  return `mcp_${randomBytes(32).toString('base64url')}`;
}

export function parseClients(raw: unknown): ClientConfig[] {
  const result = clientsFileSchema.safeParse(raw);
  if (!result.success) {
    const issues = result.error.issues.map((i) => `${i.path.join('.') || '(root)'}: ${i.message}`);
    throw new Error(`invalid clients file: ${issues.join('; ')}`);
  }
  return result.data.clients;
}

export function loadClients(path: string): ClientConfig[] {
  return parseClients(JSON.parse(readFileSync(path, 'utf8')));
}

export function toPrincipal(c: ClientConfig): Principal {
  return {
    clientId: c.id,
    scopes: new Set(c.scopes),
    ...(c.allowedTools ? { allowedTools: new Set(c.allowedTools) } : {}),
    ...(c.rateLimit ? { rateLimit: c.rateLimit } : {}),
    toolRateLimits: c.toolRateLimits,
  };
}

/** Turns a presented API key into a principal: the clients file (default) or Postgres with a Redis cache. */
export interface Authenticator {
  readonly backend: 'file' | 'postgres';
  authenticate(presentedKey: string): Principal | undefined | Promise<Principal | undefined>;
  /** Registered clients, disabled or revoked ones included (as /health has always reported). */
  count(): number | Promise<number>;
  /** Every registered client, disabled or revoked ones included (read-only admin listing). */
  list(): ClientConfig[] | Promise<ClientConfig[]>;
}

export class ClientRegistry implements Authenticator {
  readonly backend = 'file' as const;
  private readonly entries: { config: ClientConfig; digest: Buffer }[];

  constructor(clients: ClientConfig[]) {
    this.entries = clients.map((config) => ({ config, digest: Buffer.from(config.keySha256, 'hex') }));
  }

  get size(): number {
    return this.entries.length;
  }

  count(): number {
    return this.entries.length;
  }

  list(): ClientConfig[] {
    return this.entries.map((e) => e.config);
  }

  /**
   * Returns the principal for a presented key, or undefined. Every registered digest is compared
   * (no early exit) so timing does not reveal which entry, if any, was close.
   */
  authenticate(presentedKey: string): Principal | undefined {
    const presented = Buffer.from(hashKey(presentedKey), 'hex');
    let match: ClientConfig | undefined;
    for (const entry of this.entries) {
      if (timingSafeEqual(presented, entry.digest)) match = entry.config;
    }
    if (!match || match.disabled) return undefined;
    return toPrincipal(match);
  }
}

/** Extracts the token from `Authorization: Bearer <token>`; undefined when absent or malformed. */
export function bearerToken(header: string | undefined): string | undefined {
  if (!header) return undefined;
  const match = /^Bearer[ ]+([A-Za-z0-9._~+/=-]{8,512})$/.exec(header.trim());
  return match?.[1];
}
