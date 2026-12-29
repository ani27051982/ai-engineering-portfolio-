// Author: Animesh Kumar Dubey

/**
 * Verifies the audit log hash chain.
 *
 *   npm run verify-audit [-- path]   the JSON Lines file (default: AUDIT_LOG_FILE or data/audit.jsonl)
 *   npm run verify-audit -- --db     the audit_log table in Postgres (DATABASE_URL, DATABASE_SCHEMA)
 *
 * Both are checked by the same code (ChainChecker): every entry links to the previous one and its
 * hash matches its contents. For the table each client's own chain and the head row are checked too.
 * Exit code 0 when the chain is intact, 1 when tampering is detected, 2 when the log cannot be read.
 */
import { existsSync } from 'node:fs';
import { verifyAuditFile, type VerifyResult } from '../src/audit.js';
import { loadDatabaseSettings } from '../src/db/config.js';
import { verifyAuditTable } from '../src/db/audit.js';
import { createPool } from '../src/db/pool.js';

function report(result: VerifyResult, unit: string): void {
  if (result.ok) {
    console.log(`OK: ${result.entries} entries, chain intact, head ${result.headHash}`);
    if (result.unfinishedBytes) {
      console.log(`note: the file ends in ${result.unfinishedBytes} bytes of an unfinished line, as after a crash during a write; the server sets it aside at its next start`);
    }
  } else {
    console.log(`TAMPERED: ${unit} ${result.error?.line}: ${result.error?.reason} (${result.entries} entries verified before it)`);
    process.exitCode = 1;
  }
}

if (process.argv[2] === '--db') {
  const db = loadDatabaseSettings();
  if (!db) {
    console.error('--db needs DATABASE_URL');
    process.exit(2);
  }
  const pool = createPool(db);
  try {
    report(await verifyAuditTable(pool), 'seq');
  } catch (err) {
    console.error(`audit table not readable: ${err instanceof Error ? err.message : String(err)}`);
    process.exitCode = 2;
  } finally {
    await pool.end();
  }
} else {
  const path = process.argv[2] ?? process.env.AUDIT_LOG_FILE ?? 'data/audit.jsonl';
  if (!existsSync(path)) {
    console.error(`audit log not found: ${path}`);
    process.exit(2);
  }
  report(verifyAuditFile(path), 'line');
}
