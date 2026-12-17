// Author: Animesh Kumar Dubey

/**
 * Hash chain for the audit log: each entry's hash covers its content and the previous entry's hash,
 * so editing, deleting or reordering an entry breaks verification from that point on.
 */
import { canonicalJson, sha256 } from "../util/hash.js";
import { maskDeep } from "../util/pii.js";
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
  return { ...input, data: maskDeep(input.data) as Record<string, unknown> };
}

export function verifyChain(entries: AuditEntry[]): { ok: boolean; entries: number; brokenAt?: number } {
  let prev = GENESIS_HASH;
  for (const [i, e] of entries.entries()) {
    if (e.seq !== i + 1 || e.prevHash !== prev || auditHash(e) !== e.hash)
      return { ok: false, entries: entries.length, brokenAt: e.seq };
    prev = e.hash;
  }
  return { ok: true, entries: entries.length };
}
