// Author: Animesh Kumar Dubey

const NUL = String.fromCharCode(0);

/** Text that Postgres can store: no NUL characters, and no half of a surrogate pair (a cut emoji). */
export function storable(text: string): string {
  return Buffer.from(text.replaceAll(NUL, ""), "utf8").toString("utf8");
}

/** The first `max` characters, without cutting a character in half. */
export function cut(text: string, max: number): string {
  return text.length <= max ? text : storable(text.slice(0, max)).replace(/\uFFFD$/, "");
}

/** JSON for a jsonb column; every string in it is made storable. */
export function storableJson(value: unknown): string {
  return JSON.stringify(value, (_key, v: unknown) => (typeof v === "string" ? storable(v) : v));
}
