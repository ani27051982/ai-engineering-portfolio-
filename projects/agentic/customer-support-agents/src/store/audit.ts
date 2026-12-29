// Author: Animesh Kumar Dubey

/**
 * Hash chain for the audit log: each entry's hash covers its content and the previous entry's hash,
 * so editing, deleting or reordering an entry breaks verification from that point on. The head (the
 * number and hash of the newest entry, kept separately) shows when the newest entries were removed.
 */
import { canonicalJson, sha256 } from "../util/hash.js";
import { maskDeep } from "../util/pii.js";
import { storable, storableJson } from "../util/text.js";
import type { AuditEntry, AuditInput } from "./types.js";

export const GENESIS_HASH = "0".repeat(64);

export function auditHash(e: Omit<AuditEntry, "hash">): string {
  return sha256(
    canonicalJson({
      seq: e.seq,
      ts: e.ts,
      conversationId: e.conversationId ?? null,
      actor: e.actor,
      event: e.event,
      data: e.data,
      prevHash: e.prevHash,
    }),
  );
}

/** The audit log is a long-lived copy: personal data is masked before it is written. */
export function prepareAudit(input: AuditInput): AuditInput {
  const data = JSON.parse(storableJson(maskDeep(input.data))) as Record<string, unknown>;
  return { ...input, actor: storable(input.actor), data };
}

export interface AuditHead {
  seq: number;
  hash: string;
}

export function verifyChain(
  entries: AuditEntry[],
  head?: AuditHead,
): { ok: boolean; entries: number; brokenAt?: number } {
  let prev = GENESIS_HASH;
  for (const [i, e] of entries.entries()) {
    if (e.seq !== i + 1 || e.prevHash !== prev || auditHash(e) !== e.hash)
      return { ok: false, entries: entries.length, brokenAt: e.seq };
    prev = e.hash;
  }
  if (head && (head.seq !== entries.length || head.hash !== prev))
    return { ok: false, entries: entries.length, brokenAt: Math.min(entries.length, head.seq) + 1 };
  return { ok: true, entries: entries.length };
}
