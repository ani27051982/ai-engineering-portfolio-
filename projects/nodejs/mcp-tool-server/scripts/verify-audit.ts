/**
 * Verifies the audit log hash chain.
 *
 *   npm run verify-audit [-- path]   (default: AUDIT_LOG_FILE or data/audit.jsonl)
 *
 * Exit code 0 when every entry links to the previous one and its hash matches its contents,
 * 1 when tampering is detected, 2 when the file cannot be read.
 */
import { existsSync } from 'node:fs';
import { verifyAuditFile } from '../src/audit.js';

const path = process.argv[2] ?? process.env.AUDIT_LOG_FILE ?? 'data/audit.jsonl';
if (!existsSync(path)) {
  console.error(`audit log not found: ${path}`);
  process.exit(2);
}
const result = verifyAuditFile(path);
if (result.ok) {
  console.log(`OK: ${result.entries} entries, chain intact, head ${result.headHash}`);
} else {
  console.log(`TAMPERED: line ${result.error?.line}: ${result.error?.reason} (${result.entries} entries verified before it)`);
  process.exit(1);
}
