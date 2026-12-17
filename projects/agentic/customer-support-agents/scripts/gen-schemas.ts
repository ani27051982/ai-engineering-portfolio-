// Author: Animesh Kumar Dubey

/** Writes schemas/<topic>.v1.json from the zod event schemas; `--check` fails when a file is out of date. */
import { readFile, writeFile, mkdir } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { z } from "zod";
import { EVENT_SCHEMAS } from "../src/events/schemas.js";

const dir = join(dirname(fileURLToPath(import.meta.url)), "..", "schemas");
const check = process.argv.includes("--check");
let stale = 0;
await mkdir(dir, { recursive: true });
for (const [name, schema] of Object.entries(EVENT_SCHEMAS)) {
  const json = z.toJSONSchema(schema, { io: "output" }) as Record<string, unknown>;
  const doc = {
    $schema: "https://json-schema.org/draft/2020-12/schema",
    $id: `https://kestrel.example/schemas/support.${name}.v1.json`,
    title: `support.${name} v1`,
    ...Object.fromEntries(Object.entries(json).filter(([k]) => k !== "$schema")),
  };
  const text = `${JSON.stringify(doc, null, 2)}\n`;
  const file = join(dir, `support.${name}.v1.json`);
  if (check) {
    const current = await readFile(file, "utf8").catch(() => "");
    if (current !== text) {
      process.stderr.write(`${file} is out of date: run npm run schemas\n`);
      stale += 1;
    }
  } else {
    await writeFile(file, text);
    process.stdout.write(`wrote ${file}\n`);
  }
}
if (stale) process.exitCode = 1;
