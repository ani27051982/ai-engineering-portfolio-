// Author: Animesh Kumar Dubey

/** Writes schemas/<Type>.v<version>.json from the zod schemas in src/messaging/schemas.ts. */
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { MESSAGE_SCHEMAS, jsonSchemaFor, schemaFileName } from "../src/messaging/schemas.js";

const dir = process.argv[2] ?? "schemas";
mkdirSync(dir, { recursive: true });
for (const type of Object.keys(MESSAGE_SCHEMAS)) {
  writeFileSync(join(dir, schemaFileName(type)), `${JSON.stringify(jsonSchemaFor(type), null, 2)}\n`);
}
console.log(`wrote ${Object.keys(MESSAGE_SCHEMAS).length} schema files to ${dir}/`);
