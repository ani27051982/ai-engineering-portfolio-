/** Postgres settings. Postgres is used only when DATABASE_URL is set; otherwise files and memory are used. */

export interface DatabaseSettings {
  url: string;
  /** Schema for every table (search_path); tests use one schema per run. */
  schema: string;
  poolMax: number;
  /** Run pending migrations when the server starts (node-pg-migrate takes an advisory lock). */
  migrateOnStart: boolean;
}

function positiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer, got "${raw}"`);
  return value;
}

export function boolEnv(env: NodeJS.ProcessEnv, name: string, fallback: boolean): boolean {
  const raw = (env[name] ?? '').trim().toLowerCase();
  if (raw === '') return fallback;
  if (raw === 'true' || raw === '1' || raw === 'yes') return true;
  if (raw === 'false' || raw === '0' || raw === 'no') return false;
  throw new Error(`${name} must be true or false, got "${env[name]}"`);
}

export function loadDatabaseSettings(env: NodeJS.ProcessEnv = process.env): DatabaseSettings | undefined {
  const url = env.DATABASE_URL?.trim();
  if (!url) return undefined;
  const schema = env.DATABASE_SCHEMA?.trim() || 'public';
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema)) throw new Error(`DATABASE_SCHEMA must be a lowercase identifier, got "${schema}"`);
  return {
    url,
    schema,
    poolMax: positiveInt(env, 'DATABASE_POOL_MAX', 10),
    migrateOnStart: boolEnv(env, 'DB_MIGRATE_ON_START', true),
  };
}
