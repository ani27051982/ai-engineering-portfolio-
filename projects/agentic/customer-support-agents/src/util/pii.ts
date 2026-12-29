// Author: Animesh Kumar Dubey

/**
 * PII masking for logs and for anything that leaves the system of record (Kafka events, metrics
 * labels). The transcript in Postgres keeps the customer's words; logs never do.
 */
const EMAIL = /([A-Za-z0-9._%+-])[A-Za-z0-9._%+-]*@([A-Za-z0-9.-]+\.[A-Za-z]{2,})/g;
// 13 to 19 digits, optionally grouped by spaces or dashes: payment card numbers.
const CARD = /\b(?:\d[ -]?){12,18}(\d{4})\b/g;
// Phone numbers: optional +country, 9 or more digits with separators; keeps the last two digits. A
// calendar date (2026-12-05) has the same digits and is left alone.
const PHONE =
  /(?<![\w-])(?!(?:19|20)\d\d-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])(?!\d))\+?\d[\d\s().-]{7,}\d{2}(?![\w-])/g;
// A postcode only when the text says it is one (a bare five digit number is usually something else).
const POSTCODE =
  /\b(zip|zip code|postcode|post code|postal code)(\s*(?:is|:)?\s*)([A-Za-z0-9 -]{3,10}?)(?=[\s.,;!?]|$)/gi;

export function maskPii(text: string): string {
  return text
    .replace(EMAIL, (_m, first: string, domain: string) => `${first}***@${domain}`)
    .replace(CARD, (_m, last4: string) => `**** ${last4}`)
    .replace(PHONE, (m) => `***${m.replace(/\D/g, "").slice(-2)}`)
    .replace(POSTCODE, (_m, label: string, sep: string) => `${label}${sep}[masked]`);
}

/** Masks every string inside a JSON-like value (keys are kept). */
export function maskDeep(value: unknown, depth = 0): unknown {
  if (typeof value === "string") return maskPii(value);
  if (value === null || typeof value !== "object" || depth > 6) return value;
  if (Array.isArray(value)) return value.map((v) => maskDeep(v, depth + 1));
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value)) {
    out[k] =
      /^(email|postcode|phone|password|api_?key|authorization)$/i.test(k) && typeof v === "string"
        ? "[masked]"
        : maskDeep(v, depth + 1);
  }
  return out;
}
