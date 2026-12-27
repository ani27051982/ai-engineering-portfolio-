// Author: Animesh Kumar Dubey

/**
 * Text that both stores can keep. Postgres refuses U+0000 in text and jsonb, and an unpaired
 * surrogate in jsonb; SQLite takes both. Input is refused at the edge instead of failing later in
 * one store only.
 */
import { z } from "zod";

const isWellFormed = (text: string) => !/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(text);

export function isStorableText(text: string): boolean {
  return !text.includes("\u0000") && isWellFormed(text);
}

/** A string that both stores can keep; add min(), max() and so on as usual. */
export function storableString(): z.ZodString {
  return z.string().refine(isStorableText, { message: "contains a character that cannot be stored" });
}

/** The same text with every character that cannot be stored replaced by U+FFFD. */
export function toStorableText(text: string): string {
  return isStorableText(text) ? text : [...text].map((c) => (isStorableText(c) ? c : "\uFFFD")).join("");
}

/** Whether every string in a JSON value can be stored. JSON.stringify escapes exactly the characters that cannot. */
export function isStorableJson(value: unknown): boolean {
  return !/\\u(0000|d[89a-f][0-9a-f]{2})/.test(JSON.stringify(value) ?? "");
}
