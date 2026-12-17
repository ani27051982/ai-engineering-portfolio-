// Author: Animesh Kumar Dubey

/**
 * Applies pending migrations and exits: the API Deployment's init container runs
 * `node dist/src/migrate.js`. It reads DATABASE_URL and DATABASE_CA_CERT only, so the URL's sslmode
 * is honoured as in the app (sslmode=require from the cloud secret encrypts without needing the
 * provider's CA bundle), and settings meant for the app processes (Kafka, Redis) are not parsed.
 * `npm run migrate` (the node-pg-migrate CLI) stays the local shortcut.
 */
import { loadDatabaseSettings } from "./config.js";
import { runMigrations } from "./store/postgres.js";

async function main(): Promise<number> {
  const db = loadDatabaseSettings(process.env);
  if (!db.url) {
    console.error("DATABASE_URL is not set");
    return 2;
  }
  const applied = await runMigrations(db.url, (m) => console.log(m), db.caCert);
  console.log(applied.length === 0 ? "no migrations to run" : `applied: ${applied.join(", ")}`);
  return 0;
}

process.exitCode = await main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.message : String(err));
  return 1;
});
