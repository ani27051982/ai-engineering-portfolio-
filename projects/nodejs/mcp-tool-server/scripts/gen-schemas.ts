// Author: Animesh Kumar Dubey

/**
 * Writes the Kafka message schemas as JSON Schema files under schemas/, generated from the zod
 * schemas in src/events/schemas.ts. `--check` only compares and exits 1 if a file is out of date.
 */
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { jsonSchemaFile, SCHEMA_FILES } from '../src/events/schemas.js';

const dir = 'schemas';
const check = process.argv.includes('--check');
let stale = 0;
mkdirSync(dir, { recursive: true });
for (const [name, schema] of Object.entries(SCHEMA_FILES)) {
  const path = join(dir, name);
  const text = jsonSchemaFile(name, schema);
  const current = existsSync(path) ? readFileSync(path, 'utf8') : '';
  if (current === text) {
    console.log(`up to date  ${path}`);
    continue;
  }
  stale += 1;
  if (check) console.log(`OUT OF DATE ${path}`);
  else {
    writeFileSync(path, text);
    console.log(`wrote       ${path}`);
  }
}
if (check && stale > 0) process.exit(1);
